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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
)

func refine(Context) error { return nil }

// loggingPolicy embeds a policy, so it satisfies RetryPolicy without being one the SDK can run.
type loggingPolicy struct{ RetryPolicy }

func TestSerializeWritesHasRetryPolicyOnEachTaskThatEndsUpWithOne(t *testing.T) {
	dagPolicy := RetryRules(RetryOtherwise(DecideRetry()))
	dag := Dag("orders_sync", DagSpec{RetryPolicy: dagPolicy})
	dag.Task(extract, TaskSpec{TaskID: "inherits"})
	dag.Task(extract, TaskSpec{TaskID: "own", RetryPolicy: RetryRules()})
	dag.Task(extract, TaskSpec{TaskID: "opts_out", RetryPolicy: RetryNone()})
	dag.Task(
		TriggerDagRun(TriggerDagRunSpec{DagID: "downstream"}), TaskSpec{TaskID: "trigger"},
	)
	group := dag.TaskGroup("improve")
	group.Task(refine)
	group.Loop(3)

	serialized := serializedDag(t, dag)

	for _, id := range []string{"inherits", "own", "trigger", "improve.__loop_gate"} {
		assert.Equal(t, true, serializedTask(t, serialized, id)["has_retry_policy"], id)
	}
	assert.NotContains(t, serializedTask(t, serialized, "opts_out"), "has_retry_policy")
	assert.NotContains(t, serialized, "retry_policy", "a policy is Go code, so only the flag goes")
}

func TestSerializeLeavesOutHasRetryPolicyForADagWithoutAPolicy(t *testing.T) {
	dag := Dag("plain")
	dag.Task(extract)
	dag.Task(extract, TaskSpec{TaskID: "opts_out", RetryPolicy: RetryNone()})

	serialized := serializedDag(t, dag)

	assert.NotContains(t, serializedTask(t, serialized, "extract"), "has_retry_policy")
	assert.NotContains(t, serializedTask(t, serialized, "opts_out"), "has_retry_policy")
}

func TestDagAndTaskRejectARetryPolicyTheyCannotUse(t *testing.T) {
	assert.PanicsWithValue(t,
		`airflow.Dag: Dag "d": airflow.DagSpec.RetryPolicy is airflow.RetryNone(), which only `+
			"opts a task out of its Dag's policy; leave RetryPolicy nil for a Dag without one",
		func() { Dag("d", DagSpec{RetryPolicy: RetryNone()}) })
	assert.PanicsWithValue(t,
		`airflow.Dag: Dag "d": airflow.DagSpec.RetryPolicy is a nil airflow.RetryPolicyFunc`,
		func() { Dag("d", DagSpec{RetryPolicy: RetryPolicyFunc(nil)}) })

	assert.PanicsWithValue(t,
		`airflow.Dag: Dag "d": airflow.DagSpec.RetryPolicy has type airflow.loggingPolicy; `+
			"build a policy with airflow.RetryPolicyFunc, RetryRules or RetryChain",
		func() { Dag("d", DagSpec{RetryPolicy: loggingPolicy{RetryRules()}}) })

	dag := Dag("d")
	assert.PanicsWithValue(t,
		`airflow.DagRef.Task: task "extract" of Dag "d": airflow.TaskSpec.RetryPolicy has type `+
			"airflow.loggingPolicy; build a policy with airflow.RetryPolicyFunc, RetryRules or "+
			"RetryChain",
		func() { dag.Task(extract, TaskSpec{RetryPolicy: loggingPolicy{RetryRules()}}) })
	assert.PanicsWithValue(t,
		`airflow.DagRef.Task: task "extract" of Dag "d": `+
			"airflow.TaskSpec.RetryPolicy is a nil airflow.RetryPolicyFunc",
		func() { dag.Task(extract, TaskSpec{RetryPolicy: RetryPolicyFunc(nil)}) })
}

func TestServeLooksUpTheRetrySettingsOfATaskOfADag(t *testing.T) {
	taskPolicy := RetryPolicyFunc(func(RetryContext, error) RetryDecision {
		return DecideFail("own")
	})
	dagPolicy := RetryRules()
	dag := Dag("native_etl", DagSpec{RetryPolicy: dagPolicy})
	delay := time.Minute
	dag.Task(extract, TaskSpec{
		TaskID: "own", RetryPolicy: taskPolicy, Retries: 3, RetryDelay: &delay,
	})
	dag.Task(extract, TaskSpec{TaskID: "inherits"})
	dag.Task(extract, TaskSpec{TaskID: "opts_out", RetryPolicy: RetryNone(), Retries: 1})
	b := Bundle()
	b.Register(dag, TaskHandler("py_etl", "load", noop))
	source := coordinatorSource{&b.taskHandlers, &b.dags}

	own, ok := source.LookupRetrySettings("native_etl", "own")
	require.True(t, ok)
	assert.Equal(t, "own", own.Policy.(RetryPolicyFunc)(RetryContext{}, nil).Reason)
	assert.Equal(t, 3, own.Retries)
	assert.Equal(t, &delay, own.RetryDelay)

	inherits, ok := source.LookupRetrySettings("native_etl", "inherits")
	require.True(t, ok)
	assert.Same(t, dagPolicy, inherits.Policy)

	optsOut, ok := source.LookupRetrySettings("native_etl", "opts_out")
	require.True(t, ok)
	assert.Equal(t, bundle.RetrySettings{Retries: 1}, optsOut)

	for _, id := range [][2]string{{"py_etl", "load"}, {"native_etl", "load"}, {"x", "own"}} {
		_, ok := source.LookupRetrySettings(id[0], id[1])
		assert.False(t, ok, "%s.%s", id[0], id[1])
	}
}
