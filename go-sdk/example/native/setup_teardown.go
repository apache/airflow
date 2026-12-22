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

	"github.com/apache/airflow/go-sdk/airflow"
)

// newSetupTeardownDag is Python's
//
//	create_cluster >> run_query >> delete_cluster.as_teardown(setups=create_cluster)
//
// with a second cluster in a task group. A teardown is paired with the setup it takes an Inputs
// result from, or runs After.
func newSetupTeardownDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_setup_teardown", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})

	created := dag.Setup(createCluster)
	queried := dag.Task(runQuery, airflow.Inputs(created))
	dag.Teardown(deleteCluster, airflow.Inputs(created), airflow.TaskSpec{OnFailureFailDagrun: true}).
		After(queried)

	// An edge out of the group leaves from jobQuery, the last task that is not a teardown, so the
	// group's teardown runs beside report.
	job := dag.TaskGroup("job")
	jobCreated := job.Setup(createCluster)
	jobQueried := job.Task(
		runQuery,
		airflow.Inputs(jobCreated),
		airflow.TaskSpec{TaskID: "jobQuery"},
	)
	job.Teardown(deleteCluster, airflow.Inputs(jobCreated)).After(jobQueried)
	job.Before(dag.Task(report))

	return dag
}

// newTeardownAfterFailureDag fails its work task, so the Dag run fails, but the teardown still
// runs because its setup succeeded.
func newTeardownAfterFailureDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_teardown_after_failure", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})

	created := dag.Setup(createCluster)
	failed := dag.Task(failQuery, airflow.Inputs(created))
	dag.Teardown(deleteCluster, airflow.Inputs(created)).After(failed)

	return dag
}

// newTeardownFailureDag fails its teardown after the work succeeded. Only failDagrun, the
// teardown's OnFailureFailDagrun, then decides whether the Dag run fails, as Python's
// on_failure_fail_dagrun does.
func newTeardownFailureDag(dagID string, failDagrun bool) *airflow.DagRef {
	dag := airflow.Dag(dagID, airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})

	created := dag.Setup(createCluster)
	queried := dag.Task(runQuery, airflow.Inputs(created))
	dag.Teardown(failDelete, airflow.Inputs(created), airflow.TaskSpec{OnFailureFailDagrun: failDagrun}).
		After(queried)

	return dag
}

func createCluster(airflow.Context) (string, error) {
	return "cluster-1", nil
}

func runQuery(_ airflow.Context, clusterID string) (string, error) {
	return "queried " + clusterID, nil
}

func failQuery(_ airflow.Context, clusterID string) error {
	return errors.New("the query failed on " + clusterID)
}

func failDelete(_ airflow.Context, clusterID string) error {
	return errors.New("the teardown failed on " + clusterID)
}

func deleteCluster(_ airflow.Context, clusterID string) (string, error) {
	return fmt.Sprintf("deleted %s", clusterID), nil
}

func report(airflow.Context) (string, error) {
	return "reported", nil
}
