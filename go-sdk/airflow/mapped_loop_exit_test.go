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

func takeStringAndList(Context, []string, string) (int, error) { return 0, nil }

// A body task that an outside task reads both plainly and as an expand is still an expand over the
// loop, so Loop says so, where the plain read alone would be let through to Register.
func TestLoopRefusesABodyTaskThatIsBothExpandedAndReadPlainly(t *testing.T) {
	dag := Dag("d")
	body := dag.TaskGroup("refine")
	improved := body.Task(listStrings)
	dag.MappedTask(
		takeStringAndList,
		Inputs(improved, Expand(improved)),
		TaskSpec{TaskID: "outside"},
	)

	msg := panicMessage(t, func() { body.Loop(2) })

	assert.Contains(
		t,
		msg,
		`airflow.TaskGroupRef.Loop: task "outside" of Dag "d" cannot expand over task "refine.listStrings" of loop "refine" from outside the loop`,
	)
}
