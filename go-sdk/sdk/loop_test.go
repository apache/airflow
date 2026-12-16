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

package sdk

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type previousMetrics struct {
	Estimate float64 `json:"estimate"`
}

type stubSequence struct{ XComSequence }

func TestLoopUnmarshalPrevious(t *testing.T) {
	var got previousMetrics
	loop := Loop{Index: 2, Previous: map[string]any{"estimate": 1.5}}
	require.NoError(t, loop.UnmarshalPrevious(&got))
	assert.Equal(t, previousMetrics{Estimate: 1.5}, got)

	untouched := previousMetrics{Estimate: 9}
	require.NoError(t, Loop{Index: 1}.UnmarshalPrevious(&untouched))
	assert.Equal(t, previousMetrics{Estimate: 9}, untouched)

	err := Loop{Index: 2, Previous: stubSequence{}}.UnmarshalPrevious(&got)
	assert.ErrorContains(t, err, "read it with loop.Previous.(airflow.XComSequence)")
}
