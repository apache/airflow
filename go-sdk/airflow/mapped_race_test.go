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
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

// hookProbe runs a hook while a literal decodes into it, as author code in UnmarshalJSON can.
var probeHook func()

type hookProbe struct{}

func (*hookProbe) UnmarshalJSON([]byte) error { probeHook(); return nil }

func takeHookProbe(Context, hookProbe) (int, error) { return 0, nil }

func runsOnce(f func()) func() {
	var once sync.Once
	return func() { once.Do(f) }
}

// Author code that runs while the literal of a task decodes can change the Dag. The checks of
// addTask must still see that change, so the decode runs before addTask takes the Dag's lock and
// never inside it.
func TestADagChangedDuringADecodeIsSeenByTheChecks(t *testing.T) {
	t.Run("a task with the same id", func(t *testing.T) {
		dag := Dag("d")
		probeHook = runsOnce(func() { dag.Task(listStrings, TaskSpec{TaskID: "x"}) })

		msg := panicMessage(t, func() {
			dag.Task(takeHookProbe, Inputs(Literal(1)), TaskSpec{TaskID: "x"})
		})

		assert.Contains(t, msg, `Dag "d" already has a task "x"`)
		assert.Len(t, dag.tasks, 1)
	})
	t.Run("a registration", func(t *testing.T) {
		dag := Dag("d")
		probeHook = runsOnce(func() { Bundle().Register(dag) })

		msg := panicMessage(t, func() {
			dag.Task(takeHookProbe, Inputs(Literal(1)), TaskSpec{TaskID: "x"})
		})

		assert.Contains(t, msg, `Dag "d" has already been registered`)
		assert.Empty(t, dag.tasks)
	})
	t.Run("a loop that closes the group", func(t *testing.T) {
		dag := Dag("d")
		group := dag.TaskGroup("g")
		group.Task(listStrings)
		probeHook = runsOnce(func() { group.Loop(2) })

		msg := panicMessage(t, func() {
			group.Task(takeHookProbe, Inputs(Literal(1)), TaskSpec{TaskID: "x"})
		})

		assert.Contains(t, msg, "has closed")
		assert.Len(t, dag.tasks, 2, "the gate and the first task, not the new one")
	})
	t.Run("the same for an expanded literal", func(t *testing.T) {
		dag := Dag("d")
		probeHook = runsOnce(func() { dag.Task(listStrings, TaskSpec{TaskID: "x"}) })

		msg := panicMessage(t, func() {
			dag.MappedTask(takeHookProbe, Inputs(Expand(Literal([]int{1}))), TaskSpec{TaskID: "x"})
		})

		assert.Contains(t, msg, `Dag "d" already has a task "x"`)
	})
}
