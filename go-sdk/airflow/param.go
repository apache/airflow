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
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/apache/airflow/go-sdk/internal/jsonvalue"
)

// Param is one Dag or task param, as Python's Param holds it. A [DagSpec] or a [TaskSpec] takes a
// slice of them in its Params, which keeps the order that the trigger form shows.
//
// Airflow validates the conf of a run against the params of its Dag, and builds the trigger form
// from them.
//
// Go does not check a Value against its Schema when it defines the Dag. Python does, for a Dag that
// has a Schedule, and rejects a Value that its Schema rejects. Go rejects only a Required param
// there, so a scheduled Dag whose Value fails its Schema is accepted. For a param of the Dag,
// Airflow then creates no scheduled run and logs the error, and refuses a manual trigger that
// supplies no valid value. For a param of a task, the run is created, and unless its conf gives a
// valid value, the worker fails the task before it starts, with "Invalid params".
//
//	airflow.DagSpec{Params: []airflow.Param{
//		{Name: "region", Value: "us", Schema: map[string]any{"enum": []string{"us", "eu"}}},
//		{Name: "owner", Required: true, Schema: map[string]any{"type": "string"}},
//	}}
type Param struct {
	// Name is the key of the param in the params of the Dag or the task. It is not empty, and no
	// other Param of the same slice has it.
	Name string
	// Value is the default, which must be JSON that Go can encode. A nil Value is a null default
	// unless Required is set.
	Value any
	// Required means the param has no default, so the conf of the run must supply it. Airflow
	// checks the conf against the params of the Dag only, so a run that leaves out a Required
	// param of a task is still created. The worker then fails that task before it starts, with
	// "Invalid params". Python writes such a param with a default that is not
	// set. A Param with Required set cannot have a Value.
	Required bool
	// Description is the help text that the trigger form shows. An empty Description is none.
	Description string
	// Schema holds JSON Schema keys, such as "type", "enum" and "minimum", that the value of the
	// param has to match. Python takes the same keys as the keyword arguments of Param. A nil
	// Schema accepts every value. It cannot have the keys "default", "description" or "source",
	// which Airflow reads as those of the param: set the default and the description on the Param,
	// and leave the source to the SDK, which sets it. It cannot have the key "self" either, which
	// Airflow cannot load.
	Schema map[string]any
}

// paramSchemaReservedKeys are the keys that a Schema cannot have. When Airflow loads a serialized
// Dag it builds each param from default, description and source and the keys of the schema as
// keyword arguments of the same call, so a schema key with one of these names fails to load the
// Dag. So does "self", which is the first argument of that call.
var paramSchemaReservedKeys = []string{"default", "description", "source", "self"}

// checkParams returns a copy of params that shares nothing with it, in which each Value and each
// Schema is the JSON that Python's serializer would read from it. It returns an error for a Param
// that Airflow could not load or that Python's Param rejects: one with no Name, a Name that an
// earlier Param has, both Required and a Value, a Value or a Schema that JSON cannot hold, or a
// Schema with a key from paramSchemaReservedKeys. It does not check a Value against its Schema.
//
// field names params in an error, as in airflow.DagSpec.Params.
func checkParams(field string, params []Param) ([]Param, error) {
	if params == nil {
		return nil, nil
	}
	checked := make([]Param, len(params))
	seen := make(map[string]bool, len(params))
	for i, param := range params {
		where := fmt.Sprintf("%s[%d]", field, i)
		if param.Name == "" {
			return nil, fmt.Errorf("%s has no Name; set the name of the param", where)
		}
		where = fmt.Sprintf("%s[%d] %q", field, i, param.Name)
		if seen[param.Name] {
			return nil, fmt.Errorf(
				"%s has the Name of an earlier Param; a name is used once",
				where,
			)
		}
		seen[param.Name] = true
		if param.Required && param.Value != nil && isTypedNil(param.Value) {
			return nil, fmt.Errorf(
				"%s sets Required and a typed nil Value of type %T, which counts as a Value; "+
					"a required param has no default, so leave Value as a plain nil",
				where, param.Value,
			)
		}
		if param.Required && param.Value != nil {
			return nil, fmt.Errorf(
				"%s sets Required and a Value; a required param has no default, so drop one of them",
				where,
			)
		}
		checked[i] = param
		value, err := copyJSONValue(param.Value)
		if err != nil {
			return nil, fmt.Errorf("%s: Value is not JSON-serializable: %w", where, err)
		}
		checked[i].Value = value
		checked[i].Schema = nil
		for _, key := range paramSchemaReservedKeys {
			if _, ok := param.Schema[key]; ok {
				if key == "self" {
					return nil, fmt.Errorf(
						"%s: Schema has the key \"self\", which Airflow cannot load as a top-level "+
							"key of a Schema; drop it or nest it",
						where,
					)
				}
				if key == "source" {
					return nil, fmt.Errorf(
						"%s: Schema has the key \"source\", which Airflow reads as the source of the "+
							"param and the SDK writes itself; drop it",
						where,
					)
				}
				return nil, fmt.Errorf(
					"%s: Schema has the key %q, which Airflow reads as the %s of the param; "+
						"set it on the Param instead",
					where, key, key,
				)
			}
		}
		if param.Schema != nil {
			schema, err := copyJSONValue(param.Schema)
			if err != nil {
				return nil, fmt.Errorf("%s: Schema is not JSON-serializable: %w", where, err)
			}
			checked[i].Schema = schema.(map[string]any)
		}
	}
	return checked, nil
}

// isTypedNil reports whether value is a nil pointer, map, slice, func or channel held in an
// interface.
func isTypedNil(value any) bool {
	rv := reflect.ValueOf(value)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return rv.IsNil()
	}
	return false
}

// checkDagParams rejects a Required param on a Dag with a Schedule, which Python rejects too: it
// validates the params of such a Dag when it builds it, and a param with no default cannot pass,
// because a scheduled run has no conf to supply it. It is only part of that validation. Python also
// rejects a default that fails its Schema, which Go does not check, because it has no JSON Schema
// validator.
func checkDagParams(schedule string, params []Param) error {
	if schedule == "" {
		return nil
	}
	for _, param := range params {
		if param.Required {
			return fmt.Errorf(
				"airflow.DagSpec.Params has %q, which is Required, and the Dag has Schedule %q; "+
					"a scheduled run has no conf to supply it, so give the param a Value "+
					"or drop the Schedule",
				param.Name, schedule,
			)
		}
	}
	return nil
}

// copyJSONValue copies value by way of JSON, so it also rejects a value that JSON cannot hold, as
// copyConf does for a conf. A number that Go holds in a float stays a float, so 7.0 is not turned
// into 7.
func copyJSONValue(value any) (any, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var copied any
	if err := dec.Decode(&copied); err != nil {
		return nil, err
	}
	return jsonvalue.ResolveNumbersOf(copied, value, "")
}
