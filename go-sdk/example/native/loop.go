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
	"fmt"
	"math"

	"github.com/apache/airflow/go-sdk/airflow"
)

type estimateMetrics struct {
	Estimate float64 `json:"estimate"`
	Error    float64 `json:"error"`
}

// newLoopDag runs Newton's method for the square root of two in a task loop, until the error is
// small enough or ten iterations have run.
func newLoopDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_loop", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})

	refine := dag.TaskGroup("refine")
	improved := refine.Task(improveEstimate)
	evaluated := refine.Task(evaluateEstimate, airflow.Inputs(improved))
	refinement := refine.Loop(10, airflow.Until(accurateEnough, airflow.Inputs(evaluated)))

	// report reads every iteration's metrics, so it runs once the loop has stopped.
	dag.Task(reportEstimates, airflow.Inputs(evaluated))

	poll := dag.TaskGroup("poll")
	poll.Task(checkOnce)
	refinement.Before(poll.Loop(3))

	return dag
}

func improveEstimate(actx airflow.Context) (float64, error) {
	loop, err := actx.Loop()
	if err != nil {
		return 0, err
	}
	// UnmarshalPrevious leaves previous as it is in the first iteration.
	previous := estimateMetrics{Estimate: 1.0}
	if err := loop.UnmarshalPrevious(&previous); err != nil {
		return 0, err
	}
	actx.Logger().Info("refining", "iteration", loop.Index, "of", loop.MaxIterations)
	return (previous.Estimate + 2.0/previous.Estimate) / 2.0, nil
}

func evaluateEstimate(_ airflow.Context, estimate float64) (estimateMetrics, error) {
	return estimateMetrics{Estimate: estimate, Error: math.Abs(estimate*estimate - 2)}, nil
}

func accurateEnough(_ airflow.Context, result estimateMetrics) (airflow.LoopDecision, error) {
	return airflow.LoopDecision{
		Stop:   result.Error < 1e-6,
		Reason: fmt.Sprintf("error %.2g", result.Error),
	}, nil
}

func reportEstimates(actx airflow.Context, history airflow.XComSequence) (estimateReport, error) {
	n, err := history.Len()
	if err != nil {
		return estimateReport{}, err
	}
	var last estimateMetrics
	if err := history.UnmarshalAt(n-1, &last); err != nil {
		return estimateReport{}, err
	}
	actx.Logger().Info("settled", "iterations", n, "error", last.Error)
	return estimateReport{Iterations: n, Estimate: last.Estimate}, nil
}

// estimateReport is what reportEstimates returns: how many iterations the refine loop ran, and the
// estimate of the last.
type estimateReport struct {
	Iterations int     `json:"iterations"`
	Estimate   float64 `json:"estimate"`
}

// checkOnce runs once in each of the three iterations of the poll loop.
func checkOnce(actx airflow.Context) (int, error) {
	loop, err := actx.Loop()
	if err != nil {
		return 0, err
	}
	return loop.Index, nil
}

// newCappedLoopDag fails on purpose. Its gate never says stop, so the gate fails at the last
// iteration, without the retry it is given, and the task after the loop never runs.
func newCappedLoopDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_loop_capped", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})
	poll := dag.TaskGroup("poll")
	checked := poll.Task(checkOnce)
	retries := 1
	capped := poll.Loop(2, airflow.Until(
		reachedTen, airflow.Inputs(checked), airflow.TaskSpec{Retries: &retries},
	))
	capped.Before(dag.Task(afterPoll))
	return dag
}

func reachedTen(_ airflow.Context, index int) (bool, error) {
	return index >= 10, nil
}

func afterPoll(airflow.Context) error {
	return nil
}
