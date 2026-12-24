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
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	msgpack "github.com/vmihailenco/msgpack/v5"
)

func TestSerializeWritesTheParamsOfADagAsPythonWritesThem(t *testing.T) {
	dag := Dag("report", DagSpec{
		Params: []Param{
			{Name: "region", Value: "us", Schema: map[string]any{"enum": []string{"us", "eu"}}},
			{
				Name:        "days",
				Value:       7,
				Description: "Days to report",
				Schema:      map[string]any{"type": "integer", "minimum": 1},
			},
			{Name: "owner", Required: true, Schema: map[string]any{"type": "string"}},
			{Name: "note"},
			{Name: "ratio", Value: 1.0},
			{
				Name:  "filters",
				Value: map[string]any{"tags": []string{"a"}, "nested": map[string]any{"k": 1}},
			},
		},
	})
	dag.Task(ping)

	got := serializedDag(t, dag)

	const class = "airflow.sdk.definitions.param.Param"
	assertJSON(t, `[
		["region", {"__class": "`+class+`", "default": "us", "description": null, "source": null,
			"schema": {"__type": "dict", "__var": {"enum": ["us", "eu"]}}}],
		["days", {"__class": "`+class+`", "default": 7, "description": "Days to report", "source": null,
			"schema": {"__type": "dict", "__var": {"type": "integer", "minimum": 1}}}],
		["owner", {"__class": "`+class+`", "description": null, "source": null,
			"default": {"__type": "arg_not_set", "__var": null},
			"schema": {"__type": "dict", "__var": {"type": "string"}}}],
		["note", {"__class": "`+class+`", "default": null, "description": null, "source": null,
			"schema": {"__type": "dict", "__var": {}}}],
		["ratio", {"__class": "`+class+`", "default": 1, "description": null, "source": null,
			"schema": {"__type": "dict", "__var": {}}}],
		["filters", {"__class": "`+class+`", "description": null, "source": null,
			"default": {"__type": "dict", "__var": {
				"tags": ["a"], "nested": {"__type": "dict", "__var": {"k": 1}}}},
			"schema": {"__type": "dict", "__var": {}}}]
	]`, got["params"])
}

func TestSerializeKeepsAFloatDefaultAFloatAndAnIntegerDefaultAnInteger(t *testing.T) {
	dag := Dag("report", DagSpec{Params: []Param{
		{Name: "ratio", Value: 1.0},
		{Name: "days", Value: 7},
		{Name: "big", Value: int64(1) << 60},
	}})
	dag.Task(ping)
	Bundle().Register(dag)

	params := dag.serialize("/bundles/app/etl", "etl")["dag"].(map[string]any)["params"].([]any)

	defaults := make(map[string]any)
	for _, pair := range params {
		defaults[pair.([]any)[0].(string)] = pair.([]any)[1].(map[string]any)["default"]
	}
	assert.Equal(t, 1.0, defaults["ratio"])
	assert.Equal(t, int64(7), defaults["days"])
	assert.Equal(t, int64(1)<<60, defaults["big"])
}

func TestSerializeWritesNoParamsForADagWithoutThem(t *testing.T) {
	dag := Dag("report")
	dag.Task(ping)

	got := serializedDag(t, dag)

	assert.Equal(t, []any{}, got["params"])
	assert.NotContains(t, serializedTask(t, got, "ping"), "params")
}

func TestSerializeGivesATaskTheParamsOfItsDagWithItsOwnOnTop(t *testing.T) {
	dag := Dag("report", DagSpec{Params: []Param{
		{Name: "region", Value: "us", Description: "from the Dag"},
		{Name: "days", Value: 7},
	}})
	dag.Task(ping, TaskSpec{Params: []Param{
		{Name: "region", Value: "eu"},
		{Name: "dry_run", Value: false},
	}})
	dag.Task(extract)

	got := serializedDag(t, dag)

	const class = "airflow.sdk.definitions.param.Param"
	assertJSON(t, `[
		["region", {"__class": "`+class+`", "default": "eu", "description": null, "source": "task",
			"schema": {"__type": "dict", "__var": {}}}],
		["days", {"__class": "`+class+`", "default": 7, "description": null, "source": "dag",
			"schema": {"__type": "dict", "__var": {}}}],
		["dry_run", {"__class": "`+class+`", "default": false, "description": null, "source": "task",
			"schema": {"__type": "dict", "__var": {}}}]
	]`, serializedTask(t, got, "ping")["params"])
	assertJSON(t, `[
		["region", {"__class": "`+class+`", "default": "us", "description": "from the Dag", "source": "dag",
			"schema": {"__type": "dict", "__var": {}}}],
		["days", {"__class": "`+class+`", "default": 7, "description": null, "source": "dag",
			"schema": {"__type": "dict", "__var": {}}}]
	]`, serializedTask(t, got, "extract")["params"])
	// The params of the Dag keep no source, as in Python.
	assert.Nil(t, got["params"].([]any)[0].([]any)[1].(map[string]any)["source"])
}

func TestSerializeWritesTheParamsOfATaskOfADagWithNone(t *testing.T) {
	dag := Dag("report")
	dag.Task(ping, TaskSpec{Params: []Param{{Name: "dry_run", Value: false}}})

	got := serializedDag(t, dag)

	assert.Equal(t, []any{}, got["params"])
	assertJSON(t, `[["dry_run", {
		"__class": "airflow.sdk.definitions.param.Param", "default": false, "description": null,
		"source": "task", "schema": {"__type": "dict", "__var": {}}}]]`,
		serializedTask(t, got, "ping")["params"])
}

func TestSerializeGivesATriggerDagRunTheParamsOfItsDag(t *testing.T) {
	dag := Dag("report", DagSpec{Params: []Param{{Name: "region", Value: "us"}}})
	dag.Task(TriggerDagRun(TriggerDagRunSpec{DagID: "other"}), TaskSpec{TaskID: "trigger"})

	got := serializedDag(t, dag)

	params := serializedTask(t, got, "trigger")["params"].([]any)
	require.Len(t, params, 1)
	assert.Equal(t, "region", params[0].([]any)[0])
}

func TestSerializedParamsSurviveMsgpack(t *testing.T) {
	dag := Dag("report", DagSpec{Params: []Param{
		{Name: "days", Value: 7, Schema: map[string]any{"type": "integer"}},
		{Name: "owner", Required: true},
	}})
	dag.Task(ping)
	Bundle().Register(dag)

	raw, err := msgpack.Marshal(dag.serialize("/bundles/app/etl", "etl"))
	require.NoError(t, err)
	var decoded map[string]any
	require.NoError(t, msgpack.Unmarshal(raw, &decoded))

	params := decoded["dag"].(map[string]any)["params"].([]any)
	require.Len(t, params, 2)
	owner := params[1].([]any)[1].(map[string]any)["default"].(map[string]any)
	assert.Equal(t, "arg_not_set", owner["__type"])
	assert.Nil(t, owner["__var"])
}

func TestDagAndTaskShareNoParamValueWithTheCaller(t *testing.T) {
	value := map[string]any{"tags": []any{"a"}}
	schema := map[string]any{"enum": []any{"a", "b"}}
	dag := Dag("report", DagSpec{Params: []Param{{Name: "filters", Value: value, Schema: schema}}})
	dag.Task(ping, TaskSpec{Params: []Param{{Name: "filters", Value: value, Schema: schema}}})

	value["tags"].([]any)[0] = "changed"
	value["added"] = true
	schema["enum"].([]any)[0] = "changed"
	schema["added"] = true
	got := serializedDag(t, dag)

	want := `[["filters", {"__class": "airflow.sdk.definitions.param.Param", "description": null,
		"source": SOURCE,
		"default": {"__type": "dict", "__var": {"tags": ["a"]}},
		"schema": {"__type": "dict", "__var": {"enum": ["a", "b"]}}}]]`
	assertJSON(t, strings.Replace(want, "SOURCE", "null", 1), got["params"])
	assertJSON(
		t,
		strings.Replace(want, "SOURCE", `"task"`, 1),
		serializedTask(t, got, "ping")["params"],
	)
}

type unserializable struct{ F func() }

func TestDagRejectsParamsThatPythonOrAirflowRejects(t *testing.T) {
	tests := []struct {
		name string
		spec DagSpec
		want string
	}{
		{
			name: "no Name",
			spec: DagSpec{Params: []Param{{Name: "a"}, {Value: 1}}},
			want: "airflow.DagSpec.Params[1] has no Name; set the name of the param",
		},
		{
			name: "a repeated Name",
			spec: DagSpec{Params: []Param{{Name: "a"}, {Name: "a", Value: 1}}},
			want: `airflow.DagSpec.Params[1] "a" has the Name of an earlier Param; a name is used once`,
		},
		{
			name: "Required with a Value",
			spec: DagSpec{Params: []Param{{Name: "a", Required: true, Value: "x"}}},
			want: `airflow.DagSpec.Params[0] "a" sets Required and a Value; ` +
				"a required param has no default, so drop one of them",
		},
		{
			name: "Required with a Value that is a zero value",
			spec: DagSpec{Params: []Param{{Name: "a", Required: true, Value: 0}}},
			want: `airflow.DagSpec.Params[0] "a" sets Required and a Value; ` +
				"a required param has no default, so drop one of them",
		},
		{
			name: "Required with a typed nil Value",
			spec: DagSpec{Params: []Param{{Name: "a", Required: true, Value: (*int)(nil)}}},
			want: `airflow.DagSpec.Params[0] "a" sets Required and a typed nil Value of type *int, ` +
				"which counts as a Value; a required param has no default, so leave Value as a plain nil",
		},
		{
			name: "a Value that JSON cannot hold",
			spec: DagSpec{Params: []Param{{Name: "a", Value: unserializable{}}}},
			want: `airflow.DagSpec.Params[0] "a": Value is not JSON-serializable: ` +
				"json: unsupported type: func()",
		},
		{
			name: "a Value of NaN",
			spec: DagSpec{Params: []Param{{Name: "a", Value: math.NaN()}}},
			want: `airflow.DagSpec.Params[0] "a": Value is not JSON-serializable: ` +
				"json: unsupported value: NaN",
		},
		{
			name: "a Schema that JSON cannot hold",
			spec: DagSpec{
				Params: []Param{{Name: "a", Schema: map[string]any{"x": make(chan int)}}},
			},
			want: `airflow.DagSpec.Params[0] "a": Schema is not JSON-serializable: ` +
				"json: unsupported type: chan int",
		},
		{
			name: "a Schema with a default key",
			spec: DagSpec{Params: []Param{{Name: "a", Schema: map[string]any{"default": 1}}}},
			want: `airflow.DagSpec.Params[0] "a": Schema has the key "default", which Airflow reads ` +
				"as the default of the param; set it on the Param instead",
		},
		{
			name: "a Schema with a description key",
			spec: DagSpec{Params: []Param{{Name: "a", Schema: map[string]any{"description": "x"}}}},
			want: `airflow.DagSpec.Params[0] "a": Schema has the key "description", which Airflow reads ` +
				"as the description of the param; set it on the Param instead",
		},
		{
			name: "a Schema with a source key",
			spec: DagSpec{Params: []Param{{Name: "a", Schema: map[string]any{"source": "x"}}}},
			want: `airflow.DagSpec.Params[0] "a": Schema has the key "source", which Airflow reads ` +
				"as the source of the param and the SDK writes itself; drop it",
		},
		{
			name: "a Schema with a self key",
			spec: DagSpec{Params: []Param{{Name: "a", Schema: map[string]any{"self": 1}}}},
			want: `airflow.DagSpec.Params[0] "a": Schema has the key "self", which Airflow cannot ` +
				"load as a top-level key of a Schema; drop it or nest it",
		},
		{
			name: "a Required Param with a Schedule",
			spec: DagSpec{Schedule: "@daily", Params: []Param{{Name: "a", Required: true}}},
			want: `airflow.DagSpec.Params has "a", which is Required, and the Dag has Schedule "@daily"; ` +
				"a scheduled run has no conf to supply it, so give the param a Value or drop the Schedule",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.PanicsWithValue(t,
				`airflow.Dag: Dag "etl": `+tt.want,
				func() { Dag("etl", tt.spec) },
			)
		})
	}
}

func TestDagTakesASchemaWithNestedDefaultAndDescriptionKeys(t *testing.T) {
	// Only the top level of a Schema is read as keyword arguments.
	assert.NotPanics(t, func() {
		Dag("etl", DagSpec{Params: []Param{{Name: "a", Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"x": map[string]any{"type": "integer", "default": 1, "description": "x"},
			},
		}}}})
	})
}

func TestDagTakesARequiredParamWithoutASchedule(t *testing.T) {
	assert.NotPanics(t, func() {
		Dag("etl", DagSpec{Params: []Param{{Name: "owner", Required: true}}})
	})
	assert.NotPanics(t, func() {
		Dag("etl", DagSpec{Schedule: "@daily", Params: []Param{{Name: "owner", Value: "x"}}})
	})
}

func TestDagRejectsARequiredParamUnderEveryScheduleThatSchedules(t *testing.T) {
	// Python's NullTimetable, which is no Schedule, is the only timetable that does not schedule.
	for _, schedule := range []string{"@once", "@continuous", "@hourly", "0 0 * * *"} {
		t.Run(schedule, func(t *testing.T) {
			assert.PanicsWithValue(
				t,
				`airflow.Dag: Dag "etl": airflow.DagSpec.Params has "a", which is Required, and the Dag `+
					fmt.Sprintf(
						"has Schedule %q; ",
						schedule,
					)+
					"a scheduled run has no conf to supply it, so give the param a Value or drop the Schedule",
				func() {
					Dag("etl", DagSpec{
						Schedule:      schedule,
						MaxActiveRuns: 1,
						Params:        []Param{{Name: "a", Required: true}},
					})
				},
			)
		})
	}
}

func pong(Context) error { return nil }

// callsDag is a Param Value whose MarshalJSON adds a task to the Dag, as an author's method that
// reaches back into the Dag could.
type callsDag struct{ dag *DagRef }

func (c callsDag) MarshalJSON() ([]byte, error) {
	c.dag.Task(pong)
	return []byte(`1`), nil
}

func TestTaskChecksParamsWithoutHoldingTheDagLock(t *testing.T) {
	dag := Dag("etl")
	done := make(chan struct{})
	go func() {
		defer close(done)
		dag.Task(ping, TaskSpec{Params: []Param{{Name: "a", Value: callsDag{dag}}}})
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Task deadlocked: it holds the lock of the Dag while it marshals a Param Value")
	}
	assert.NotNil(t, dag.tasksByID["ping"])
	assert.NotNil(t, dag.tasksByID["pong"])
}

func TestTaskRejectsParamsThatPythonOrAirflowRejects(t *testing.T) {
	tests := []struct {
		name   string
		params []Param
		want   string
	}{
		{
			name:   "no Name",
			params: []Param{{Value: 1}},
			want:   "airflow.TaskSpec.Params[0] has no Name; set the name of the param",
		},
		{
			name:   "a repeated Name",
			params: []Param{{Name: "a"}, {Name: "a"}},
			want:   `airflow.TaskSpec.Params[1] "a" has the Name of an earlier Param; a name is used once`,
		},
		{
			name:   "Required with a Value",
			params: []Param{{Name: "a", Required: true, Value: 1}},
			want: `airflow.TaskSpec.Params[0] "a" sets Required and a Value; ` +
				"a required param has no default, so drop one of them",
		},
		{
			name:   "a Value that JSON cannot hold",
			params: []Param{{Name: "a", Value: unserializable{}}},
			want: `airflow.TaskSpec.Params[0] "a": Value is not JSON-serializable: ` +
				"json: unsupported type: func()",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag := Dag("etl")
			assert.PanicsWithValue(t,
				`airflow.DagRef.Task: task "ping" of Dag "etl": `+tt.want,
				func() { dag.Task(ping, TaskSpec{Params: tt.params}) },
			)
		})
	}
}

func TestTaskTakesARequiredParamOfADagWithASchedule(t *testing.T) {
	// Python validates only the params of the Dag, and the run's conf is validated against those.
	assert.NotPanics(t, func() {
		Dag("etl", DagSpec{Schedule: "@daily"}).
			Task(ping, TaskSpec{Params: []Param{{Name: "owner", Required: true}}})
	})
}
