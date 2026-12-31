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

func TestFirstMapCallableMismatchSaysHowToFixIt(t *testing.T) {
	msg := panicMessage(t, func() {
		d := Dag("d")
		d.MappedTask(
			takeIntArg,
			Inputs(Expand(d.Task(listStrings)).Map(func(n int) (int, error) { return n, nil })),
			TaskSpec{TaskID: "x"},
		)
	})
	assert.Contains(t, msg, "declare its parameter as the element type of the source, or as any")
}

func TestAMapCallableAfterAZipIsToldToTakeASlice(t *testing.T) {
	msg := panicMessage(t, func() {
		d := Dag("d")
		d.MappedTask(
			takeAnyArg,
			Inputs(Expand(d.Task(listStrings, TaskSpec{TaskID: "a"})).
				Zip(Expand(d.Task(listStrings, TaskSpec{TaskID: "b"}))).
				Map(func(v any) (any, error) { return v, nil })),
			TaskSpec{TaskID: "x"},
		)
	})
	assert.Contains(t, msg, "declare its parameter as []any, or a slice or array")
	assert.NotContains(t, msg, "or as any")
}

func TestFillValueOfAZeroZipPanicsWithAMessage(t *testing.T) {
	assert.Contains(
		t,
		panicMessage(t, func() { (&ZipRef{}).FillValue(1) }),
		"not a Zip that ExpandRef.Zip returned",
	)
}

func listProbes(Context) ([]decodeProbe, error)          { return nil, nil }
func takeProbeSlice(Context, []decodeProbe) (int, error) { return 0, nil }

func TestAFillValueDecodesWithoutTheDagLock(t *testing.T) {
	lockedDag = Dag("d")
	a := lockedDag.Task(listProbes, TaskSpec{TaskID: "a"})
	b := lockedDag.Task(listProbes, TaskSpec{TaskID: "b"})

	finishes(t, func() {
		lockedDag.MappedTask(takeProbeSlice, Inputs(Expand(a).Zip(Expand(b)).FillValue(1)),
			TaskSpec{TaskID: "x"})
	})

	assert.Contains(t, lockedDag.tasksByID, "added_by_unmarshal")
}

func listHookProbes(Context) ([]hookProbe, error)          { return nil, nil }
func takeHookProbeSlice(Context, []hookProbe) (int, error) { return 0, nil }

func TestADagChangedDuringAFillValueDecodeIsSeenByTheChecks(t *testing.T) {
	dag := Dag("d")
	a := dag.Task(listHookProbes, TaskSpec{TaskID: "a"})
	b := dag.Task(listHookProbes, TaskSpec{TaskID: "b"})
	probeHook = runsOnce(func() { dag.Task(listStrings, TaskSpec{TaskID: "x"}) })

	msg := panicMessage(t, func() {
		dag.MappedTask(
			takeHookProbeSlice,
			Inputs(Expand(a).Zip(Expand(b)).FillValue(1)),
			TaskSpec{TaskID: "x"},
		)
	})

	assert.Contains(t, msg, `Dag "d" already has a task "x"`)
}
