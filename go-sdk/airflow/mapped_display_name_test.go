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

// Python and core keep the display name of a mapped task in partial_kwargs as task_display_name,
// where an unmapped operator has _task_display_name.
func TestSerializeWritesTheDisplayNameOfAMappedTaskAsCoreReadsIt(t *testing.T) {
	dag := Dag("mapped")
	files := dag.Task(produceFiles)
	addMapped(t, dag, measureTwo, TaskSpec{TaskID: "measure", TaskDisplayName: "Measure files"},
		partialLiteral(t, "raw"), expanded(refSource(files)))
	dag.Task(produceOwners, TaskSpec{TaskID: "plain", TaskDisplayName: "A plain task"})

	got := serializedDag(t, dag)

	mapped := serializedTask(t, got, "measure")
	partial := mapped["partial_kwargs"].(map[string]any)
	assert.Equal(t, "Measure files", partial["task_display_name"])
	assert.NotContains(t, partial, "_task_display_name")
	assert.NotContains(t, mapped, "_task_display_name")
	assert.Equal(t, "A plain task", serializedTask(t, got, "plain")["_task_display_name"])
}
