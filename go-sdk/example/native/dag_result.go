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
	"github.com/apache/airflow/go-sdk/airflow"
)

// newDagResultDag reports total and labels as its result, as Python's @result does. extract and
// audit are not results, so the run's result leaves them out.
func newDagResultDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_dag_result", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})

	rows := dag.Task(extractRows)
	dag.Task(totalRows, airflow.TaskSpec{ReturnsDagResult: true}, airflow.Inputs(rows))
	dag.Task(labelRows, airflow.TaskSpec{ReturnsDagResult: true}, airflow.Inputs(rows))
	dag.Task(auditRows, airflow.Inputs(rows))

	return dag
}

func extractRows(airflow.Context) ([]int, error) { return []int{3, 5, 8}, nil }

// totalRows also pushes an XCom of its own, which the Dag run's result leaves out: only the return
// value is part of it.
func totalRows(actx airflow.Context, rows []int) (int, error) {
	if err := actx.Client().PushXCom(actx, actx.TaskInstance(), "row_count", len(rows)); err != nil {
		return 0, err
	}
	sum := 0
	for _, r := range rows {
		sum += r
	}
	return sum, nil
}

func labelRows(_ airflow.Context, rows []int) (map[string]int, error) {
	return map[string]int{"count": len(rows)}, nil
}

func auditRows(_ airflow.Context, rows []int) (int, error) { return len(rows), nil }
