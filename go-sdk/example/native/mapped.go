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

package main

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
)

type copyJob struct {
	Src string `json:"src"`
	Dst string `json:"dst"`
}

// newMappedDag shows every form of a mapped task: Expand over a task, a literal and a map, Map,
// Zip with a fill value, Concat, a struct for each instance, a nil result, a skip, and a reduce.
func newMappedDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_mapped", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})

	files := dag.Task(listFiles)
	owners := dag.Task(listOwners)
	extra := dag.Task(listExtraFiles)

	sizes := dag.MappedTask(measure,
		airflow.Inputs(airflow.Literal("csv"), airflow.Expand(files).Map(trimName)))
	dag.MappedTask(tag, airflow.Inputs(airflow.Expand(owners)))
	dag.MappedTask(pair, airflow.Inputs(
		airflow.Expand(files).Zip(airflow.Expand(extra)).FillValue("-")))
	dag.MappedTask(chain, airflow.Inputs(airflow.Expand(files).Concat(airflow.Expand(extra))))
	dag.MappedTask(copyFile, airflow.Inputs(airflow.Expand(airflow.Literal([]copyJob{
		{Src: "a.csv", Dst: "x/a.csv"}, {Src: "b.csv", Dst: "x/b.csv"},
	}))))
	grid := dag.MappedTask(cell, airflow.Inputs(
		airflow.Expand(
			airflow.Literal([]int{1, 2}),
		),
		airflow.Expand(airflow.Literal([]int{10, 20})),
	))
	sometimes := dag.MappedTask(
		maybe,
		airflow.Inputs(airflow.Expand(airflow.Literal([]int{1, 2, 3}))),
	)
	nothing := dag.MappedTask(
		maybeNil,
		airflow.Inputs(airflow.Expand(airflow.Literal([]int{1, 2}))),
	)

	dag.Task(total, airflow.Inputs(sizes), airflow.TaskSpec{TaskID: "total"})
	dag.Task(gridTotal, airflow.Inputs(grid))
	// An instance of sometimes is skipped, and the default trigger rule would skip countSkips with it.
	dag.Task(countSkips, airflow.Inputs(sometimes),
		airflow.TaskSpec{TriggerRule: airflow.TriggerRuleNoneFailed})
	dag.Task(countNulls, airflow.Inputs(nothing))

	return dag
}

func listFiles(
	airflow.Context,
) ([]string, error) {
	return []string{" a.csv", "b.csv ", "c.csv"}, nil
}

func listExtraFiles(airflow.Context) ([]string, error) { return []string{"d.csv"}, nil }

func listOwners(airflow.Context) (map[string]string, error) {
	return map[string]string{"north": "ana", "south": "bo"}, nil
}

func trimName(name string) (string, error) {
	if name == "" {
		return "", airflow.SkipTask
	}
	return strings.TrimSpace(name), nil
}

// measure labels its instance with the file it reads, and reports how many instances there are.
func measure(actx airflow.Context, format, file string) (int, error) {
	if err := airflow.SetRenderedMapIndex(actx, file); err != nil {
		return 0, err
	}
	count := 0
	if n := actx.TaskInstance().ExpandedTICount; n != nil {
		count = *n
	}
	return len(file)*10 + count, nil
}

func tag(actx airflow.Context, owner airflow.Entry[string]) (string, error) {
	return owner.Key + "=" + owner.Value, nil
}

func pair(actx airflow.Context, both []any) (string, error) { return fmt.Sprint(both...), nil }

func chain(actx airflow.Context, file string) (string, error) { return file, nil }

func copyFile(
	actx airflow.Context,
	job copyJob,
) (string, error) {
	return job.Src + ">" + job.Dst, nil
}

func cell(actx airflow.Context, row, col int) (int, error) { return row * col, nil }

// maybe skips the instance for 2.
func maybe(actx airflow.Context, n int) (int, error) {
	if n == 2 {
		return 0, fmt.Errorf("nothing to do for %d: %w", n, airflow.SkipTask)
	}
	return n, nil
}

// maybeNil returns a nil result for 1, which is an element like any other.
func maybeNil(actx airflow.Context, n int) (*int, error) {
	if n == 1 {
		return nil, nil
	}
	return &n, nil
}

func total(actx airflow.Context, sizes airflow.XComSequence) (int, error) {
	n, err := sizes.Len()
	if err != nil {
		return 0, err
	}
	var all []int
	for v, err := range sizes.All() {
		if err != nil {
			return 0, err
		}
		all = append(all, int(v.(int64)))
	}
	sum := 0
	for _, v := range all {
		sum += v
	}
	actx.Logger().Info("measured", "instances", n, "sum", sum)
	return sum, nil
}

func gridTotal(actx airflow.Context, cells airflow.XComSequence) (int, error) {
	var all []int
	n, err := cells.Len()
	if err != nil {
		return 0, err
	}
	if err := cells.UnmarshalSlice(0, n, &all); err != nil {
		return 0, err
	}
	sum := 0
	for _, v := range all {
		sum += v
	}
	return sum, nil
}

func countSkips(actx airflow.Context, results airflow.XComSequence) (int, error) {
	return results.Len()
}

func countNulls(actx airflow.Context, results airflow.XComSequence) (int, error) {
	var all []*int
	n, err := results.Len()
	if err != nil {
		return 0, err
	}
	if err := results.UnmarshalSlice(0, n, &all); err != nil {
		return 0, err
	}
	nulls := 0
	for _, v := range all {
		if v == nil {
			nulls++
		}
	}
	return nulls, nil
}

// newMappedFailuresDag fails on purpose. It has an instance whose Map callable fails and is
// retried, then fails the task, and a task whose callable skips every instance.
func newMappedFailuresDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_mapped_failures", airflow.DagSpec{
		Queue: "golang",
		Description: "Fails on purpose: a Map callable fails one instance after its retry, " +
			"and another task's callable skips every instance.",
	})
	files := dag.Task(listFiles)
	// A short delay keeps the run fast.
	retryDelay := 5 * time.Second
	oneRetry := 1
	dag.MappedTask(
		measure,
		airflow.Inputs(airflow.Literal("csv"), airflow.Expand(files).Map(failOnB)),
		airflow.TaskSpec{TaskID: "fails", Retries: &oneRetry, RetryDelay: &retryDelay},
	)
	dag.MappedTask(
		measure,
		airflow.Inputs(airflow.Literal("csv"), airflow.Expand(files).Map(skipAll)),
		airflow.TaskSpec{TaskID: "skips"},
	)
	return dag
}

func failOnB(name string) (string, error) {
	if strings.Contains(name, "b") {
		return "", errors.New("b.csv is not allowed")
	}
	return name, nil
}

func skipAll(string) (string, error) { return "", airflow.SkipTask }

// newMappedLoopDag has a mapped task as the terminal task of a loop body, which feeds the gate.
func newMappedLoopDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_mapped_loop", airflow.DagSpec{Queue: "golang"})
	rounds := dag.TaskGroup("rounds")
	seed := rounds.Task(seedNumbers)
	doubled := rounds.MappedTask(doubleAll, airflow.Inputs(airflow.Expand(seed)))
	rounds.Loop(3, airflow.Until(enough, airflow.Inputs(doubled)))
	dag.Task(collect, airflow.Inputs(doubled))
	return dag
}

func seedNumbers(airflow.Context) ([]int, error) { return []int{1, 2, 3}, nil }

func doubleAll(actx airflow.Context, n int) (int, error) { return n * 2, nil }

// enough stops the loop after its second iteration, whose gate also reads the three instances of
// that iteration.
func enough(actx airflow.Context, doubled airflow.XComSequence) (airflow.LoopDecision, error) {
	loop, err := actx.Loop()
	if err != nil {
		return airflow.LoopDecision{}, err
	}
	n, err := doubled.Len()
	return airflow.LoopDecision{Stop: loop.Index >= 2, Reason: fmt.Sprint(n, " results")}, err
}

func collect(_ airflow.Context, all airflow.XComSequence) (int, error) { return all.Len() }
