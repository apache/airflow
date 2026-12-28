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

import "github.com/apache/airflow/go-sdk/airflow"

// newParamsDag declares the params that Airflow validates the conf of a run against, and builds the
// trigger form from. region and days have defaults, and owner has none, so a run has to supply it.
// The task adds a param of its own on top of the params of the Dag.
func newParamsDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_params", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
		Params: []airflow.Param{
			{
				Name:   "region",
				Value:  "us",
				Schema: map[string]any{"type": "string", "enum": []string{"us", "eu"}},
			},
			{
				Name:        "days",
				Value:       7,
				Description: "Days to report",
				Schema:      map[string]any{"type": "integer", "minimum": 1},
			},
			{Name: "owner", Required: true, Schema: map[string]any{"type": "string"}},
		},
	})
	dag.Task(declared, airflow.TaskSpec{
		Params: []airflow.Param{
			{Name: "dry_run", Value: false, Schema: map[string]any{"type": "boolean"}},
		},
	})
	return dag
}

func declared(airflow.Context) (string, error) {
	return "params declared", nil
}
