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

package execution

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// A gate is a task, so a gate that raises Python's AirflowSkipException ends skipped, and Airflow
// makes no further iteration, as it does for any gate that does not succeed.
func TestRunTaskSkipsAGateWhoseUntilReturnsSkipTask(t *testing.T) {
	for _, shouldRetry := range []bool{false, true} {
		for name, err := range map[string]error{
			"the sentinel": sdk.SkipTask,
			"wrapped":      fmt.Errorf("nothing to decide: %w", sdk.SkipTask),
		} {
			t.Run(fmt.Sprintf("%s, should_retry %t", name, shouldRetry), func(t *testing.T) {
				gate := newUntilGate(t, func(contexttest.Context) (gateVerdict, error) {
					return gateVerdict{}, err
				})

				result := runGate(t, gate, loopAt(1, 3), shouldRetry)

				state, ok := result.(genmodels.TaskState)
				require.True(t, ok, "got %T", result)
				assert.Equal(t, genmodels.TaskStateStateSkipped, state.State)
				assert.Nil(t, state.LoopDecision, "a skipped gate carries no decision")
			})
		}
	}
}
