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

func createCluster(Context) (string, error) { return "cluster", nil }
func runQuery(Context, string) error        { return nil }
func deleteCluster(Context, string) error   { return nil }
func finish(Context) error                  { return nil }
func inspectCluster(Context) error          { return nil }

func serializedRole(
	task map[string]any,
) []any {
	return []any{task["is_setup"], task["is_teardown"]}
}

func TestSetupAndTeardownSerializeTheirRole(t *testing.T) {
	dag := Dag("etl")
	created := dag.Setup(createCluster)
	queried := dag.Task(runQuery, Inputs(created))
	dag.Teardown(deleteCluster, Inputs(created)).After(queried)

	out := serializedDag(t, dag)
	assert.Equal(t, []any{true, nil}, serializedRole(serializedTask(t, out, "createCluster")))
	assert.Equal(t, []any{nil, nil}, serializedRole(serializedTask(t, out, "runQuery")))
	teardown := serializedTask(t, out, "deleteCluster")
	assert.Equal(t, []any{nil, true}, serializedRole(teardown))
	assert.Equal(t, "all_done_setup_success", teardown["trigger_rule"])
	assert.NotContains(t, teardown, "on_failure_fail_dagrun")
	// The setup is paired with its teardown by the edge that Inputs draws.
	assert.Equal(
		t,
		[]any{"deleteCluster", "runQuery"},
		serializedTask(t, out, "createCluster")["downstream_task_ids"],
	)
	assert.NotContains(t, serializedTask(t, out, "runQuery"), "trigger_rule")
}

func TestTeardownWritesOnFailureFailDagrun(t *testing.T) {
	dag := Dag("etl")
	created := dag.Setup(createCluster)
	dag.Teardown(deleteCluster, Inputs(created), TaskSpec{OnFailureFailDagrun: true})

	teardown := serializedTask(t, serializedDag(t, dag), "deleteCluster")
	assert.Equal(t, true, teardown["on_failure_fail_dagrun"])
	assert.Equal(t, true, teardown["is_teardown"])
}

func TestSetupAndTeardownTakeWhatTaskTakes(t *testing.T) {
	dag := Dag("etl")
	group := dag.TaskGroup("job")
	created := group.Setup(
		createCluster,
		TaskSpec{TaskID: "create", TriggerRule: TriggerRuleAllDone},
	)
	deleted := group.Teardown(
		deleteCluster,
		Inputs(created),
		TaskSpec{TaskID: "delete", Retries: ptr(2)},
	)
	triggered := dag.Teardown(
		TriggerDagRun(TriggerDagRunSpec{DagID: "other"}),
		TaskSpec{TaskID: "trigger"},
	)

	assert.Equal(t, "job.create", created.taskID)
	assert.Equal(t, "job.delete", deleted.taskID)
	assert.Same(t, group, deleted.group)
	assert.True(t, created.isSetup)
	assert.True(t, deleted.isTeardown)
	assert.True(t, triggered.isTeardown)

	out := serializedDag(t, dag)
	// A setup may set a trigger rule.
	assert.Equal(t, "all_done", serializedTask(t, out, "job.create")["trigger_rule"])
	assert.Equal(t, "all_done_setup_success", serializedTask(t, out, "job.delete")["trigger_rule"])
	assert.EqualValues(t, 2, serializedTask(t, out, "job.delete")["retries"])
	assert.Equal(t, true, serializedTask(t, out, "trigger")["is_teardown"])
	assert.Equal(t, "all_done_setup_success", serializedTask(t, out, "trigger")["trigger_rule"])
}

func TestOnFailureFailDagrunPanicsOutsideATeardown(t *testing.T) {
	spec := TaskSpec{OnFailureFailDagrun: true}
	const want = "airflow.TaskSpec.OnFailureFailDagrun is true, and only a task from DagRef.Teardown " +
		"or TaskGroupRef.Teardown may set it"
	for name, add := range map[string]func(*DagRef){
		"Task":        func(d *DagRef) { d.Task(ping, spec) },
		"Setup":       func(d *DagRef) { d.Setup(ping, spec) },
		"If":          func(d *DagRef) { d.If(isReady, spec) },
		"Switch":      func(d *DagRef) { d.Switch(pickPath, spec) },
		"group Task":  func(d *DagRef) { d.TaskGroup("g").Task(ping, spec) },
		"group Setup": func(d *DagRef) { d.TaskGroup("g").Setup(ping, spec) },
		"group If":    func(d *DagRef) { d.TaskGroup("g").If(isReady, spec) },
		"group Switch": func(d *DagRef) {
			d.TaskGroup("g").Switch(pickPath, spec)
		},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { add(Dag("etl")) }), want)
		})
	}
	assert.NotPanics(t, func() { Dag("etl").Teardown(ping, spec) })
	assert.NotPanics(t, func() { Dag("etl").TaskGroup("g").Teardown(ping, spec) })
}

func TestTeardownPanicsOnATriggerRule(t *testing.T) {
	for _, rule := range []TriggerRule{TriggerRuleAllDone, TriggerRuleAllDoneSetupSuccess} {
		t.Run(string(rule), func(t *testing.T) {
			spec := TaskSpec{TriggerRule: rule}
			for _, add := range []func(){
				func() { Dag("etl").Teardown(ping, spec) },
				func() { Dag("etl").TaskGroup("g").Teardown(ping, spec) },
			} {
				msg := panicMessage(t, add)
				assert.Contains(t, msg, "airflow.TaskSpec.TriggerRule is")
				assert.Contains(
					t,
					msg,
					"a teardown always runs with the trigger rule \"all_done_setup_success\"",
				)
			}
		})
	}
}

func TestRegisterRejectsATaskDownstreamOfASetupWithAnotherTriggerRule(t *testing.T) {
	want := func(setup string) string {
		return `airflow.BundleRef.Register: Dag "etl": task "runQuery" is downstream of setup ` +
			`"` + setup + `" and has the trigger rule "all_done": ` +
			`Setup tasks must be followed with trigger rule airflow.TriggerRuleAllSuccess`
	}
	for name, tc := range map[string]struct {
		build func(*DagRef)
		setup string
	}{
		"Inputs": {setup: "createCluster", build: func(d *DagRef) {
			d.Task(runQuery, Inputs(d.Setup(createCluster)), TaskSpec{TriggerRule: TriggerRuleAllDone})
		}},
		"After": {setup: "createCluster", build: func(d *DagRef) {
			created := d.Setup(createCluster)
			d.Task(finish, TaskSpec{TaskID: "runQuery", TriggerRule: TriggerRuleAllDone}).After(created)
		}},
		"Before": {setup: "createCluster", build: func(d *DagRef) {
			queried := d.Task(finish, TaskSpec{TaskID: "runQuery", TriggerRule: TriggerRuleAllDone})
			d.Setup(createCluster).Before(queried)
		}},
		"group edge": {setup: "job.createCluster", build: func(d *DagRef) {
			job := d.TaskGroup("job")
			job.Setup(createCluster)
			queried := d.Task(finish, TaskSpec{TaskID: "runQuery", TriggerRule: TriggerRuleAllDone})
			job.Before(queried)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			dag := Dag("etl")
			tc.build(dag)
			assert.Equal(t, want(tc.setup), panicMessage(t, func() { Bundle().Register(dag) }))
			assert.False(t, dag.registered)
		})
	}
}

func TestRegisterAllowsATeardownAndAllSuccessTasksDownstreamOfASetup(t *testing.T) {
	dag := Dag("etl")
	created := dag.Setup(createCluster)
	dag.Task(runQuery, Inputs(created), TaskSpec{TriggerRule: TriggerRuleAllSuccess})
	dag.Teardown(deleteCluster, Inputs(created))
	dag.Task(finish, TaskSpec{TriggerRule: TriggerRuleAllDone}).After(dag.Task(inspectCluster))
	assert.NotPanics(t, func() { Bundle().Register(dag) })
}

func TestSetupAndTeardownPanicOnABadTaskLikeTaskDoes(t *testing.T) {
	assert.Contains(
		t,
		panicMessage(t, func() { Dag("etl").Setup("not a function") }),
		"airflow.DagRef.Setup",
	)
	assert.Contains(
		t,
		panicMessage(t, func() { Dag("etl").Teardown(nil) }),
		"airflow.DagRef.Teardown",
	)
	dag := Dag("etl")
	dag.Setup(ping)
	assert.Contains(t, panicMessage(t, func() { dag.Teardown(ping) }), `already has a task "ping"`)
	group := dag.TaskGroup("g")
	assert.Contains(
		t,
		panicMessage(t, func() { (&TaskGroupRef{}).Setup(ping) }),
		"airflow.TaskGroupRef.Setup",
	)
	assert.Contains(
		t,
		panicMessage(t, func() { (&TaskGroupRef{}).Teardown(ping) }),
		"airflow.TaskGroupRef.Teardown",
	)
	Bundle().Register(dag)
	assert.Contains(
		t,
		panicMessage(t, func() { group.Setup(inspectCluster) }),
		"already been registered",
	)
	assert.Contains(
		t,
		panicMessage(t, func() { dag.Teardown(inspectCluster) }),
		"already been registered",
	)
}

func TestAnEdgeOutOfAGroupLeavesFromTheLastTaskThatIsNotATeardown(t *testing.T) {
	dag := Dag("etl")
	job := dag.TaskGroup("job")
	created := job.Setup(createCluster)
	queried := job.Task(runQuery, Inputs(created))
	deleted := job.Teardown(deleteCluster, Inputs(created))
	deleted.After(queried)
	reported := dag.Task(finish)
	job.Before(reported)

	out := serializedDag(t, dag)
	assert.Equal(
		t,
		[]any{"finish", "job.deleteCluster"},
		serializedTask(t, out, "job.runQuery")["downstream_task_ids"],
	)
	assert.NotContains(t, serializedTask(t, out, "job.deleteCluster"), "downstream_task_ids")
	assert.NotContains(
		t,
		serializedTask(t, out, "job.createCluster")["downstream_task_ids"],
		"finish",
	)
	assert.Empty(t, deleted.downstreams)
	assert.Equal(t, []string{"job.runQuery"}, taskIDs(reported.upstreams))
}

func TestAnEdgeIntoAGroupGoesToItsRootsSetupsIncluded(t *testing.T) {
	dag := Dag("etl")
	prepared := dag.Task(finish)
	job := dag.TaskGroup("job")
	created := job.Setup(createCluster)
	job.Task(runQuery, Inputs(created))
	prepared.Before(job)
	Bundle().Register(dag)

	assert.Equal(t, []string{"job.createCluster"}, taskIDs(prepared.downstreams))
}

func TestGroupLeavesLookThroughChainedTeardowns(t *testing.T) {
	dag := Dag("etl")
	job := dag.TaskGroup("job")
	created := job.Setup(createCluster)
	queried := job.Task(runQuery, Inputs(created))
	first := job.Teardown(deleteCluster, Inputs(created), TaskSpec{TaskID: "first"})
	second := job.Teardown(deleteCluster, Inputs(created), TaskSpec{TaskID: "second"})
	first.After(queried)
	second.After(first)
	other := job.Task(inspectCluster)
	other.Before(second)
	reported := dag.Task(finish)
	job.Before(reported)
	Bundle().Register(dag)

	// Neither teardown is a last task. They stand for the non-teardown tasks upstream of them that
	// run no other non-teardown task in the group, and an edge from a setup to a teardown is not
	// followed.
	assert.ElementsMatch(
		t,
		[]string{"job.runQuery", "job.inspectCluster"},
		taskIDs(reported.upstreams),
	)
}

func TestRegisterRejectsAnEdgeOutOfAGroupOfASetupAndItsTeardown(t *testing.T) {
	dag := Dag("etl")
	job := dag.TaskGroup("job")
	created := job.Setup(createCluster)
	job.Teardown(deleteCluster, Inputs(created))
	reported := dag.Task(finish)
	job.Before(reported)

	// Python finds no leaf for the group. With nothing upstream of it, Python makes finish depend on
	// itself and raises a cycle error.
	assert.Equal(t,
		`airflow.BundleRef.Register: Dag "etl": the edge from task group "job" to task "finish" `+
			`leaves from no task: each last task of the group is a teardown that follows only setups, `+
			`and no task is found upstream of the group or in a group that holds it. Add a task after `+
			`the setups that is not a teardown, or an upstream to the group`,
		panicMessage(t, func() { Bundle().Register(dag) }),
	)
	assert.False(t, dag.registered)
	assert.Empty(t, reported.upstreams)
}

func TestRegisterRejectsAnEdgeOutOfAGroupWhoseTaskLeadsOnlyToASetup(t *testing.T) {
	dag := Dag("etl")
	job := dag.TaskGroup("job")
	inspected := job.Task(inspectCluster)
	created := job.Setup(createCluster)
	created.After(inspected)
	job.Teardown(deleteCluster, Inputs(created))
	job.Before(dag.Task(finish))

	// inspectCluster is followed by the setup, so the group still has no last task to leave from,
	// and Python raises a cycle error here too.
	assert.Contains(t, panicMessage(t, func() { Bundle().Register(dag) }),
		`the edge from task group "job" to task "finish" leaves from no task`)
}

func TestRegisterRejectsAnEdgeOutOfAGroupWithNoLastTaskWhateverItLeadsTo(t *testing.T) {
	// Python accepts these Dags, but leaves from the last tasks of the whole Dag, so nothing after
	// the group waits for it. Go rejects them like the edge to a plain task.
	for name, build := range map[string]func(d *DagRef, job *TaskGroupRef){
		"teardown": func(d *DagRef, job *TaskGroupRef) { job.Before(d.Teardown(loopCleanup)) },
		"group of a teardown": func(d *DagRef, job *TaskGroupRef) {
			after := d.TaskGroup("after")
			after.Teardown(loopCleanup)
			job.Before(after)
		},
		"setup with its own teardown": func(d *DagRef, job *TaskGroupRef) {
			created := d.Setup(createCluster)
			d.Teardown(deleteCluster, Inputs(created))
			job.Before(created)
		},
		"empty group": func(d *DagRef, job *TaskGroupRef) { job.Before(d.TaskGroup("after")) },
	} {
		t.Run(name, func(t *testing.T) {
			dag := Dag("etl")
			job := dag.TaskGroup("job")
			job.Teardown(deleteCluster, Inputs(job.Setup(createCluster)))
			build(dag, job)
			assert.Contains(t, panicMessage(t, func() { Bundle().Register(dag) }),
				`the edge from task group "job" to `)
			assert.False(t, dag.registered)
		})
	}
}

func TestAnEdgeOutOfAGroupOfASetupAndItsTeardownLeavesFromTheTaskBeforeIt(t *testing.T) {
	dag := Dag("etl")
	extracted := dag.Task(inspectCluster)
	job := dag.TaskGroup("job")
	created := job.Setup(createCluster)
	job.Teardown(deleteCluster, Inputs(created))
	reported := dag.Task(finish)
	extracted.Before(job)
	job.Before(reported)
	Bundle().Register(dag)

	assert.Equal(t, []string{"inspectCluster"}, taskIDs(reported.upstreams))
}

func TestLoopPanicsOnASetupOrTeardownInItsBody(t *testing.T) {
	for kind, add := range map[string]func(*TaskGroupRef){
		"setup":    func(g *TaskGroupRef) { g.Setup(createCluster) },
		"teardown": func(g *TaskGroupRef) { g.Teardown(loopCleanup) },
		"nested setup": func(g *TaskGroupRef) {
			g.TaskGroup("inner").Setup(createCluster)
		},
	} {
		t.Run(kind, func(t *testing.T) {
			dag := Dag("etl")
			body := dag.TaskGroup("refine")
			add(body)
			body.Task(loopStep)
			msg := panicMessage(t, func() { body.Loop(3) })
			assert.Contains(
				t,
				msg,
				`airflow.TaskGroupRef.Loop: task group "refine" of Dag "etl" holds `,
			)
			assert.Contains(t, msg, "; a loop body cannot hold a setup or teardown task")
			assert.Nil(t, body.loop)
		})
	}
}

func TestGroupLeavesSkipTeardownsOfNestedGroups(t *testing.T) {
	dag := Dag("etl")
	outer := dag.TaskGroup("outer")
	inner := outer.TaskGroup("inner")
	created := inner.Setup(createCluster)
	queried := inner.Task(runQuery, Inputs(created))
	inner.Teardown(deleteCluster, Inputs(created)).After(queried)
	reported := dag.Task(finish)
	outer.Before(reported)
	Bundle().Register(dag)

	assert.Equal(t, []string{"outer.inner.runQuery"}, taskIDs(reported.upstreams))
}

func TestGroupLeavesSkipAnUpstreamOutsideTheGroup(t *testing.T) {
	dag := Dag("etl")
	inspected := dag.Task(inspectCluster)
	job := dag.TaskGroup("job")
	created := job.Setup(createCluster)
	queried := job.Task(runQuery, Inputs(created))
	job.Teardown(deleteCluster, Inputs(created)).After(queried, inspected)
	reported := dag.Task(finish)
	job.Before(reported)
	Bundle().Register(dag)

	// The teardown stands for its upstream tasks in the group only, as in Python's get_leaves.
	assert.Equal(t, []string{"job.runQuery"}, taskIDs(reported.upstreams))
}

func TestGroupLeavesVisitATeardownReachedTwiceOnce(t *testing.T) {
	dag := Dag("etl")
	job := dag.TaskGroup("job")
	created := job.Setup(createCluster)
	queried := job.Task(runQuery, Inputs(created))
	first := job.Teardown(deleteCluster, Inputs(created), TaskSpec{TaskID: "first"})
	left := job.Teardown(deleteCluster, Inputs(created), TaskSpec{TaskID: "left"})
	right := job.Teardown(deleteCluster, Inputs(created), TaskSpec{TaskID: "right"})
	last := job.Teardown(deleteCluster, Inputs(created), TaskSpec{TaskID: "last"})
	first.After(queried)
	left.After(first)
	right.After(first)
	last.After(left, right)
	reported := dag.Task(finish)
	job.Before(reported)
	Bundle().Register(dag)

	assert.Equal(t, []string{"job.runQuery"}, taskIDs(reported.upstreams))
}

func TestRegisterRejectsAnEdgeOutOfANestedGroupThatFindsNoTaskAfterClimbing(t *testing.T) {
	dag := Dag("etl")
	outer := dag.TaskGroup("outer")
	inner := outer.TaskGroup("inner")
	inner.Teardown(deleteCluster, Inputs(inner.Setup(createCluster)))
	inner.Before(dag.Task(finish))

	// Neither group has a last task, and nothing runs before either of them.
	assert.Contains(t, panicMessage(t, func() { Bundle().Register(dag) }),
		`the edge from task group "outer.inner" to task "finish" leaves from no task`)
	assert.False(t, dag.registered)
}

func TestAnEdgeOutOfANestedGroupWithNoLastTaskStepsOverItsParent(t *testing.T) {
	dag := Dag("etl")
	inspected := dag.Task(inspectCluster)
	outer := dag.TaskGroup("outer")
	inner := outer.TaskGroup("inner")
	created := inner.Setup(createCluster)
	inner.Teardown(deleteCluster, Inputs(created))
	inspected.Before(outer)
	reported := dag.Task(finish)
	inner.Before(reported)
	Bundle().Register(dag)

	// Neither group has a last task, so the edge leaves from what runs before the outer group.
	assert.Equal(t, []string{"inspectCluster"}, taskIDs(reported.upstreams))
}
