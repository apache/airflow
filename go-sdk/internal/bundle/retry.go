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

package bundle

import (
	"time"

	"github.com/apache/airflow/go-sdk/internal/retry"
)

// RetrySettings is what a Dag says about retrying one of its tasks.
type RetrySettings struct {
	// Policy is the task's retry policy, or else its Dag's. It is nil for a task without one.
	Policy retry.Policy
	// Retries is the task's Retries, 0 when the TaskSpec sets none.
	Retries int
	// RetryDelay is the task's RetryDelay, nil when the TaskSpec sets none.
	RetryDelay *time.Duration
}

// RetrySettingsLookup finds the retry settings of a task of a Dag from airflow.Dag. A task handler
// has none, since airflow.TaskHandler takes no TaskSpec.
type RetrySettingsLookup interface {
	LookupRetrySettings(dagID, taskID string) (RetrySettings, bool)
}
