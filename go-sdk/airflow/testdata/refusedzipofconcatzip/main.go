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

// Command refusedzipofconcatzip writes a shape of mapped input that Python refuses and the Go method sets leave out.
// It must not compile. TestRefusedMappedShapesDoNotCompile builds it and expects that failure.
package main

import "github.com/apache/airflow/go-sdk/airflow"

func list(airflow.Context) ([]string, error) { return nil, nil }

func trim(s string) (string, error) { return s, nil }

func main() {
	dag := airflow.Dag("d")
	a, b, c := dag.Task(
		list,
	), dag.Task(
		list,
		airflow.TaskSpec{TaskID: "b"},
	), dag.Task(
		list,
		airflow.TaskSpec{TaskID: "c"},
	)
	_, _, _ = a, b, c
	_ = trim
	_ = dag
	_ = airflow.Expand(a).Concat(b).Zip(airflow.Expand(c).Zip(b))
}
