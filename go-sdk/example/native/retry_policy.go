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
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
)

// authError is an error a retry can never fix.
type authError struct{ user string }

func (e *authError) Error() string { return "credentials of " + e.user + " were rejected" }

// newRetryPolicyDag meets the Dag's retry policy in each way a task can: one inherits it, one
// replaces it, one opts out, and one fails without asking it. The tasks are independent, so each
// one's tries show what its policy decided.
func newRetryPolicyDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_retry_policy", airflow.DagSpec{
		Queue:       "golang",
		Description: "Retry policies declared in Go. Some tasks fail on purpose.",
		Tags:        []string{"go", "native"},
		RetryPolicy: airflow.RetryRules(
			airflow.RetryOn[*authError](airflow.DecideFail("bad credentials")),
		),
	})
	noDelay := time.Duration(0)
	hourDelay := time.Hour
	zero, one, two, three := 0, 1, 2, 3

	// The Dag's policy fails it on its first try, whatever its Retries.
	dag.Task(login, airflow.TaskSpec{Retries: &three})
	// Its own policy retries it at once, instead of after its RetryDelay, and it succeeds on its
	// second try.
	dag.Task(fetchQuotes, airflow.TaskSpec{
		Retries:    &two,
		RetryDelay: &hourDelay,
		RetryPolicy: airflow.RetryPolicyFunc(
			func(airflow.RetryContext, error) airflow.RetryDecision {
				return airflow.DecideRetry(
					airflow.WithRetryDelay(0), airflow.WithRetryReason("rate limited"),
				)
			},
		),
	})
	// Rescheduled twice without using a retry, then failed with the bound as its reason. Retries is
	// set so that [core] default_task_retries cannot retry it after the bound.
	dag.Task(waitForCluster, airflow.TaskSpec{
		Retries: &zero,
		RetryPolicy: airflow.RetryRules(airflow.RetryOtherwise(airflow.DecideReschedule(
			2, 0, airflow.WithRetryDelay(5*time.Second), airflow.WithRetryReason("still busy"),
		))),
	})
	// Opted out of the Dag's policy, so its Retries apply to the same error.
	dag.Task(loginWithoutPolicy, airflow.TaskSpec{
		Retries: &one, RetryDelay: &noDelay, RetryPolicy: airflow.RetryNone(),
	})
	// FailTask fails it without asking the Dag's policy and without using its Retries.
	dag.Task(checkRegion, airflow.TaskSpec{Retries: &three})

	return dag
}

func login(airflow.Context) error { return &authError{user: "reports"} }

func loginWithoutPolicy(airflow.Context) error { return &authError{user: "reports"} }

func fetchQuotes(actx airflow.Context) (int, error) {
	if actx.TaskInstance().TryNumber == 1 {
		return 0, errors.New("429 Too Many Requests")
	}
	return 42, nil
}

func waitForCluster(airflow.Context) error { return errors.New("cluster is busy") }

func checkRegion(airflow.Context) error {
	return fmt.Errorf("reading the region: %w", airflow.FailTask(errors.New("REGION is not set")))
}
