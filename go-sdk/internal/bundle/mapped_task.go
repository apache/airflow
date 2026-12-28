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

import "reflect"

// MapFn is one Map callable of an expanded input: func(T) (U, error).
type MapFn struct {
	Fn reflect.Value
	// In is T, the type the callable takes, and Out is U, the type it returns.
	In, Out reflect.Type
	// Name is the callable's name for an error message.
	Name string
}

// MappedTask is the Task of a mapped task of a Dag from airflow.Dag. It runs the wrapped Task for
// each instance, with the arguments that the runtime resolved through the supervisor, so the
// runtime needs to know which parameters an Expand fills and which Map callables to run.
type MappedTask struct {
	Task
	// Expanded holds the type of each parameter that an Expand fills, by its argument name.
	Expanded map[string]reflect.Type
	// MapFns holds the Map callables of an expanded input, by argument name, in the order they
	// run. An input without a Map has no entry.
	MapFns map[string][]MapFn
}

// DagDocumenter is a Bundle that can serialize one Dag, which the runtime sends to the supervisor
// so that the Python sidecar can resolve the arguments of one instance of a mapped task.
type DagDocumenter interface {
	// SerializeDag returns the {"__version", "dag"} document of the Dag.
	SerializeDag(dagID, fileloc, relativeFileloc string) (map[string]any, error)
}
