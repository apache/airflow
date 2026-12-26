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
