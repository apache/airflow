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

// Package mappedstub holds the task handlers that a Python Dag's mapped @task.stub tasks run: the
// Python side maps the tasks, and Airflow resolves each instance's arguments before a handler runs.
package mappedstub

import (
	"fmt"

	"github.com/apache/airflow/go-sdk/airflow"
)

// Shout takes one element of a list that Python expands, after its map() ran.
func Shout(actx airflow.Context, word string) (string, error) {
	return word + "!", nil
}

// Tag takes one item of a dict that Python expands, which arrives as an airflow.Entry.
func Tag(actx airflow.Context, item airflow.Entry[int]) (string, error) {
	return fmt.Sprintf("%s=%d", item.Key, item.Value), nil
}

// Pair takes one tuple of a zip, which arrives as a slice of the parts' elements.
func Pair(actx airflow.Context, both []any) (string, error) {
	return fmt.Sprint(both...), nil
}

// Total reads every instance of a mapped task, which Airflow sends as a sequence.
func Total(actx airflow.Context, lengths airflow.XComSequence) (int, error) {
	var all []int
	n, err := lengths.Len()
	if err != nil {
		return 0, err
	}
	if err := lengths.UnmarshalSlice(0, n, &all); err != nil {
		return 0, err
	}
	sum := 0
	for _, v := range all {
		sum += v
	}
	return sum, nil
}

// Length skips the instance for an empty word, as Python's AirflowSkipException would.
func Length(actx airflow.Context, word string) (int, error) {
	if word == "" {
		return 0, fmt.Errorf("an empty word has no length: %w", airflow.SkipTask)
	}
	return len(word), nil
}
