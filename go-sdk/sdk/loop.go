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
	"encoding/json"
	"errors"
	"fmt"
)

// NotInLoop is what airflow.Context.Loop reports for a task that does not run in a task loop.
// Check it with errors.Is(err, sdk.NotInLoop), or with airflow.NotInLoop, which is the same value.
var NotInLoop = errors.New("not in a loop")

// Loop is the iteration of a task loop that a task runs in, as airflow.Context.Loop returns it. It
// is handed back by value, as [DagRun] is: the fields are the runtime's answer, not state for a
// handler to write.
type Loop struct {
	// Index counts the iterations from 1.
	Index int
	// MaxIterations is the bound that the loop was made with.
	MaxIterations int
	// Previous is the result of the loop's terminal task in the iteration before this one, as it
	// arrived: nil at Index 1, and an [XComSequence] when the terminal task is mapped. Decode it
	// into a type with [Loop.UnmarshalPrevious].
	Previous any
}

// UnmarshalPrevious decodes [Loop.Previous] into out with encoding/json, as
// [XComSequence.UnmarshalAt] decodes an element. out must be a non-nil pointer. It leaves out
// untouched at the first iteration, which has no previous result.
//
// It fails when the terminal task is mapped: Previous is then an XComSequence, which is read
// element by element with loop.Previous.(sdk.XComSequence) rather than decoded whole.
func (l Loop) UnmarshalPrevious(out any) error {
	if l.Previous == nil {
		return nil
	}
	if _, ok := l.Previous.(XComSequence); ok {
		return errors.New(
			"the previous result of the loop is an XComSequence, because the loop's terminal " +
				"task is mapped; read it with loop.Previous.(airflow.XComSequence)",
		)
	}
	data, err := json.Marshal(l.Previous)
	if err != nil {
		return fmt.Errorf("marshaling the previous result of the loop: %w", err)
	}
	return json.Unmarshal(data, out)
}
