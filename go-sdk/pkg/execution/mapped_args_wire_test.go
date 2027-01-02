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
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// A wire shape that Airflow should never send follows should_retry, as Python's failure before the
// task starts does. A refusal that every try would meet again does not retry.
func TestMappedInstanceFollowsShouldRetryForAMalformedWireShape(t *testing.T) {
	cases := map[string]struct {
		stored  []genmodels.TaskArgBinding
		replies []sequenceReply
		retries bool
	}{
		"stored entry that is not a map": {
			stored: []genmodels.TaskArgBinding{"bogus"}, retries: true,
		},
		"resolved entry that is not a map": {
			stored: paramBindings("arg0"),
			replies: []sequenceReply{
				okReply(map[string]any{"type": "ArgBindingsResult", "bindings": []any{"bogus"}}),
			},
			retries: true,
		},
		"sequence without a task id": {
			stored: paramBindings("arg0"),
			replies: []sequenceReply{literalReply(
				map[string]any{"name": "arg0", "kind": "sequence"},
			)},
			retries: true,
		},
		"unknown stored kind": {
			stored:  []genmodels.TaskArgBinding{map[string]any{"name": "arg0", "kind": "template"}},
			retries: false,
		},
		"kwargs stored kind": {
			stored:  []genmodels.TaskArgBinding{map[string]any{"name": "arg0", "kind": "kwargs"}},
			retries: false,
		},
	}
	for name, tt := range cases {
		for _, shouldRetry := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				task := mappedTask(
					t,
					func(contexttest.Context, sdk.XComSequence) error { return nil },
					nil,
					nil,
				)

				result, _ := mappedRun{
					task: task, bindings: tt.stored, shouldRetry: shouldRetry, replies: tt.replies,
				}.run(t)

				if tt.retries && shouldRetry {
					_, isRetry := result.(genmodels.RetryTask)
					assert.True(t, isRetry, "got %T", result)
					return
				}
				assertTaskState(t, result, genmodels.TaskStateStateFailed)
			})
		}
	}
}
