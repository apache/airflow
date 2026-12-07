<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# ADR-0018: Task Execution Context Across Lang SDKs

## Status

Proposed. Amended to add Dag params and the rest of the Python context keys.

## Context

The Python Task SDK context holds the same value in many places: `context["run_id"]`,
`context["dag_run"].run_id`, `context["ti"].run_id` and `context["ti"].dag_run.run_id`. Each is
mutable, so they can disagree. The Lang SDKs are drifting the same way, and since they are still
experimental, fixing them now is cheap. The Python Task SDK is out of scope.

Python also puts Dag params and about 40 other keys in the context. A Lang SDK runtime has no Python
Dag object and cannot read Airflow config, and some keys only make sense in Python.

## Decision

Lang SDKs expose the task execution context as one read-only `ti` object with a nested `dagRun`, and
store every value once.

```
ti
  taskId               string
  mapIndex             int         -1 when the task is not mapped
  tryNumber            int
  maxTries             int
  startDate            timestamp
  params               map         resolved on the worker, see Params
  dagRun
    dagId              string
    runId              string
    runType            enum
    runAfter           timestamp
    logicalDate        timestamp   nullable
    dataIntervalStart  timestamp   nullable
    dataIntervalEnd    timestamp   nullable
    conf               map         empty when the run has no conf
    startDate          timestamp   nullable
    clearNumber        int
    partitionKey       string      nullable
    partitionDate      timestamp   nullable
    triggeringUserName string      nullable
```

The context is a container. Each SDK names keys in its own language's convention.

An SDK may also expose `dagRun` at the top level, pointing at `ti.dagRun`, for convenience. This is
optional. An SDK must not add it if its context mapping is mutable.

`ti` may also expose read-only aliases of `dagRun` fields, such as `ti.dagId` pointing at
`ti.dagRun.dagId`, for convenience. These are optional too.

### Params

A Dag definition serializes its params in the same format Python uses. A required param, one with no
default, is written as `"default": {"__type": "arg_not_set", "__var": null}`, as Python writes it.
`"default": null` is a null default, so a run without that key in its `conf` passes when the schema
allows null. A task's `params` holds the Dag params with its own added on top. Run creation does not change. The server validates the run
`conf` against the Dag params, whatever `[core] dag_run_conf_overrides_params` says, and builds the
trigger form from them.

Python resolves params on the worker when a task starts. Only the worker reads
`dag_run_conf_overrides_params`. Lang SDK tasks follow the same split, with the Python coordinator
on the worker doing the resolving:

```
API server, run endpoint (ti.is_stub gate)
  sends the serialized task's params as stored; no config read, no validation
        |
        v
coordinator on the worker (Python)
  task params, then dagRun.conf on top when this worker's dag_run_conf_overrides_params is on,
  then validation, as process_params does; a failure fails the try before the runtime starts
        |
        v
Lang SDK runtime
  ti.params holds the resolved values
```

Lang SDK runtimes therefore have no merge or validation code of their own. A Python Dag with a stub
TaskHandler gets its params the same way.

### Other Python context keys

| Python key | Lang SDKs |
|---|---|
| `ti`, `task_instance`, `run_id`, `try_number`, `map_index`, `dag_run`, `logical_date`, `data_interval_start`, `data_interval_end`, `params`, `partition_key`, `partition_date` | Fields above |
| `prev_data_interval_start_success`, `prev_data_interval_end_success`, `prev_start_date_success`, `prev_end_date_success` | Client method returning the previous successful Dag run |
| `var`, `conn` | Existing client methods for variables and connections |
| `expanded_ti_count` | [ADR-0016](0016-mapped-tasks-across-lang-sdks.md) |
| `loop` | [ADR-0017](0017-task-loops-across-lang-sdks.md) |
| `inlets`, `outlets`, `inlet_events`, `outlet_events`, `triggering_asset_events` | ADR-0019 (assets) |
| `exception`, `reason`, `callback`, `deadline` | ADR-0020 (callbacks) |
| `task_reschedule_count` | ADR-0028 (sensors) |
| `task_state_store`, `asset_state_store` | Not supported yet, left to a later ADR |
| `ds`, `ds_nodash`, `ts`, `ts_nodash`, `ts_nodash_with_tz`, `task_instance_key_str`, `macros` | Not supported. They are Jinja helpers; format `logicalDate` with the language's own tools |
| `dag`, `task`, `templates_dict`, `map_index_template`, `test_mode` | Not supported. They are Python objects or belong to Python operators |

Future ADRs may add fields for new SDK features. A new field must still be stored only once; any
duplication must be raised explicitly in that ADR and agreed on.

## Consequences

The Go, Java and TypeScript SDKs each need a breaking change to match this shape. They make it
without a deprecation period.

`TIRunContext` gains a field for the task's serialized params, so the Execution API needs a new
version. The run endpoint already loads the serialized task for stub tasks, so this adds no extra
read.
