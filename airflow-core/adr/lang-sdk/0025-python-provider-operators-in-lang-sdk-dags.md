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

# ADR-0025: Python Provider Operators in Lang SDK Dags

## Status

Proposed.

## Context

[ADR-0009](0009-provider-operators-as-generated-dsl.md) lets a Lang SDK Dag use a Python provider operator through a
generated binding, and runs the task on a Python worker. It does not say how a Dag author gets the binding, or how a
Python worker runs a task from a Dag file that Python cannot import. ADR-0026 covers providers implemented in a Lang
SDK.

## Decision

1. **Each SDK has one binding package per Python provider, versioned as the provider.** A binding is named with the
   language that implements the provider, `python`, as ADR-0026 names every binding. This replaces the
   `go-sdk/airflowprovider/` namespace of ADR-0009:

   | | TypeScript | Go | Java |
   |---|---|---|---|
   | Package | `@apache-airflow/providers-python-amazon` | module `github.com/apache/airflow/go-sdk/providers/python/amazon/v9` | `org.apache.airflow:airflow-provider-python-amazon` |
   | Import | subpath `aws/operators/s3` | package `amazon` | package `org.apache.airflow.providers.python.amazon.aws.operators.s3` |

   A Go module path must end in `/vN` from major version 2, so a Go binding carries the provider's major version in
   its path, and its imports change with each provider major. A binding has the Python class name and only
   serializes. A TypeScript binding is a `defineProviderOperator` without an implementation, a Go binding a
   `provider.Define` with a nil constructor, and a Java binding a builder whose `build()` returns an `OperatorTask`.
   One package covers the whole provider, because a Dag keeps only the operators it imports (ADR-0026 spike results).
   For that, a TypeScript binding package sets `"sideEffects": false` and marks each operator `/* @__PURE__ */`, and
   a Go binding registers nothing in `init()`.
2. **Bindings are generated from an operator spec, committed, and checked by prek**, as ADR-0009 decisions 3 and 4
   say. A prek hook in the Airflow repository imports each operator that `provider.yaml` lists. It reads
   `template_fields` and the `__init__` signature of every class in the operator's MRO up to `BaseOperator`, because
   an operator passes most arguments on through `**kwargs`. It writes the provider's `operator-spec.json`. Each SDK
   has a generator, also a prek hook, that turns every spec into that SDK's binding package:

   ```
   providers/amazon/src/airflow/providers/amazon/aws/operators/s3.py
     prek: spec hook          imports the class, reads template_fields and __init__ up to BaseOperator,
                              skips an operator that has a required argument JSON cannot hold,
                              and drops an optional argument JSON cannot hold
   providers/amazon/operator-spec.json
     prek: TS generator    -> ts-sdk/providers/python/amazon/      @apache-airflow/providers-python-amazon
     prek: Go generator    -> go-sdk/providers/python/amazon/      package amazon
     prek: Java generator  -> java-sdk/providers/python/amazon/    org.apache.airflow:airflow-provider-python-amazon
   ```

   The spec holds a JSON Schema of each operator's arguments. Properties are abridged here:

   ```json
   {
     "package": "apache-airflow-providers-amazon",
     "version": "9.42.0",
     "operators": {
       "airflow.providers.amazon.aws.operators.s3.S3CreateObjectOperator": {
         "is_sensor": false,
         "template_fields": ["aws_conn_id", "data", "extra_args", "region_name", "s3_bucket", "s3_key", "verify"],
         "args": {
           "type": "object",
           "properties": {
             "aws_conn_id": {"type": ["string", "null"], "default": "aws_default"},
             "s3_bucket": {"type": ["string", "null"]},
             "s3_key": {"type": "string"},
             "data": {"type": "string"},
             "replace": {"type": "boolean", "default": false}
           },
           "required": ["s3_key", "data"]
         }
       }
     }
   }
   ```

   `aws_conn_id` comes from `AwsBaseOperator`. The arguments of `BaseOperator` itself are task options, not spec
   properties (decision 5). A union keeps its members that JSON can hold, so `data: str | bytes` becomes a string.
   Because each argument has its SDK's type, a wrong argument fails when the Dag project is type checked or
   compiled, before the Dag is deployed. The generators map each schema type to the SDK's type:

   | Python | JSON Schema | TypeScript | Go | Java |
   |---|---|---|---|---|
   | `str` | `string` | `string` | `string` | `String` |
   | `int` / `float` | `integer` / `number` | `number` | `int64` / `float64` | `long` / `double` |
   | `bool` | `boolean` | `boolean` | `bool` | `boolean` |
   | `list[T]` | `array` | `T[]` | `[]T` | `List<T>` |
   | `dict` | `object` | `Record<string, unknown>` | `map[string]any` | `Map<String, Object>` |
   | `datetime` | `string`, `format: date-time` | `Date` | `time.Time` | `Instant` |
   | `timedelta` | `number` of seconds | `Duration` | `time.Duration` | `Duration` |

   An optional argument is a pointer in Go, such as `*bool`, and one left nil is left out of `_operator_kwargs`, so
   the operator takes Python's default. A nil slice or map is unset too. In TypeScript, `timedelta | int` is
   `Duration | number`, and a plain number is the integer.

3. **The binding writes the task that Python would write.** `task_type` and `_task_module` name the Python class.
   `_operator_kwargs` holds the arguments as the argument bindings of
   [ADR-0007](0007-taskflow-across-language-boundary.md), in plain JSON with a `value_schema` for a datetime or a
   timedelta. A template string is a literal. Another task's result is an `xcom` binding and an upstream edge. It must
   be the whole argument, and the argument must be in `template_fields`, because Python resolves an `XComArg` only
   there. An `xcom` binding anywhere else fails when the Dag is built. `is_stub` is set, so the Execution API reads
   the task when it starts. A `provider_operator` marker, `{classpath, language}`, names the operator and the
   language that implements it. Dag parsing looks up no handler for a task with the marker (ADR-0013), and the
   scheduler's "`is_stub` and no binding" check passes it.
4. **The task runs on a Python worker.** It does not take the Dag's queue. It takes `[operators] default_queue`, or
   the queue set on the task, which must be one that a Python worker serves.
5. **The Python worker builds the operator from the run context.** It cannot import the Dag file, because a
   coordinator's importer claims it. `TIRunContext.provider_operator` carries the class path, the argument bindings,
   the Dag's edges, and the task's `BaseOperator` arguments: `do_xcom_push`, `outlets` (ADR-0019),
   `execution_timeout`, `retries` and `retry_delay`. The task runner reads them from the operator, so they go to its
   constructor. The runner imports the class, converts each literal by its `value_schema`, and builds the operator in
   a Dag whose other tasks are placeholders with the same IDs and edges. An `xcom` binding becomes the `XComArg` of
   its placeholder, and the runner fails the task if the argument is not in the class's `template_fields`. From there
   the task runs as any Python operator: templates render, then `pre_execute`, `execute` and `post_execute` run, the
   task runner enforces `execution_timeout`, and the result is pushed as `return_value` unless `do_xcom_push` is
   false.
6. **Users install each half where it runs.** The binding is a dependency of the Dag project. The Python provider is
   pip-installed in the Python worker image, at the version the binding was generated from.
7. **Each SDK has an untyped escape hatch, `useOperator`, for an operator without a binding.** Bindings cover the
   operators of released providers. `useOperator` covers the rest, such as an operator from a newer provider version
   or a custom operator in the worker image. It takes the operator's Python class path and the arguments by their
   Python names. The class path can name an operator implemented in any language (ADR-0026), so a Go Dag can use an
   operator implemented in TypeScript the same way, and `useOperator` sits in each SDK's root package. It writes the
   same task as a binding (decision 3), so switching to a binding later changes only the Dag code. Nothing checks
   the class path or the arguments before the task runs. The task's queue must be one that the implementing runtime
   serves. Without one set on the task, it takes `[operators] default_queue`, as a binding's task does:

   | | TypeScript | Go | Java | Python |
   |---|---|---|---|---|
   | Call | `dag.task(id, useOperator(classpath), kwargs)` | `airflow.UseOperator(classpath, kwargs)` | `OperatorTask.useOperator(classpath, kwargs)` | `use_operator(classpath, kwargs, task_id=..., ...)` |
   | Import | `@apache-airflow/ts-sdk` | `github.com/apache/airflow/go-sdk/airflow` | `org.apache.airflow.sdk.OperatorTask` | `airflow.sdk` (ADR-0026) |

   A value is a JSON value, a datetime or timedelta of the SDK's own type, or another task's result as the whole
   argument, as in a binding. A TypeScript task's `kwargs` are its inputs, which `dag.task` takes third.

## Execution

```
Lang SDK Dag      dag.task("write", S3CreateObjectOperator, {...})
  serialize       task_type, _task_module, _operator_kwargs, is_stub, provider_operator marker
scheduler         queues the task on its own queue, or [operators] default_queue
Python worker     the supervisor starts the Python task runner, not a coordinator
  ti_run          the API server fills TIRunContext.provider_operator {classpath, kwargs, downstream_task_ids,
                  BaseOperator arguments} from the Dag version's serialized task
  task runner     no importer can load the Dag file, so it builds the task:
                  import classpath, convert kwargs, placeholders for the other tasks
                  render templates, pre_execute, execute, post_execute, push return_value
```

A task that holds no `provider_operator` fails as it does today.

## Example

TypeScript:

```ts
import { Dag } from "@apache-airflow/ts-sdk";
import { S3CreateObjectOperator } from "@apache-airflow/providers-python-amazon/aws/operators/s3";

const dag = new Dag("store_report", { queue: "typescript" });
const report = dag.task("build_report", async (): Promise<string> => JSON.stringify({ total: 120 }));
dag.task(
  "write_report",
  S3CreateObjectOperator,
  { s3Bucket: "reports", s3Key: "runs/{{ run_id }}.json", data: report },
  { retries: 2 },
);
```

Go:

```go
import (
    "github.com/apache/airflow/go-sdk/airflow"
    "github.com/apache/airflow/go-sdk/providers/python/amazon/v9"
)

func storeReport() *airflow.DagRef {
    dag := airflow.Dag("store_report", airflow.DagSpec{Queue: "golang"})
    report := dag.Task(buildReport, airflow.TaskSpec{TaskID: "build_report"})
    replace := true
    dag.Task(amazon.S3CreateObjectOperator(amazon.S3CreateObjectOperatorArgs{
        S3Key:   airflow.Of("s3://reports/runs/{{ run_id }}.json"),
        Data:    airflow.ResultOf[string](report),
        Replace: &replace,
    }), airflow.TaskSpec{TaskID: "write_report"})
    return dag
}
```

Java, interface style and annotation style:

```java
import org.apache.airflow.providers.python.amazon.aws.operators.s3.S3CreateObjectOperator;

public class StoreReportInterface {
  public static DagDef build() {
    var dag = new DagDef("store_report").config("queue", "java");
    TaskRef<String> report = dag.task("build_report", BuildReport.class);
    dag.task("write_report",
        S3CreateObjectOperator.builder().s3Bucket("reports").s3Key("runs/{{ run_id }}.json").data(report).build());
    return dag;
  }
}

@Airflow.Dag(id = "store_report", queue = "java")
public class StoreReport {
  // Runs when the Dag is built, and returns the task to add.
  @Airflow.Task(id = "write_report")
  public OperatorTask<Object> writeReport() {
    return S3CreateObjectOperator.builder()
        .s3Bucket("reports").s3Key("runs/{{ run_id }}.json").data("{\"total\": 120}").build();
  }
}
```

## Consequences

- Python operators need no Lang SDK runtime support. The worker builds and runs them as Python operators.
- An operator reads only the IDs and edges of its Dag. A placeholder Dag has no task groups, so an operator that
  names a group, such as a branch to a group, does not resolve it.
- A provider task cannot be mapped.
- A task from `useOperator` gets no type checks. A wrong class path, argument name or value type fails the task when
  it starts, with the error of the runtime that builds the operator. So does an `xcom` binding on an argument outside
  `template_fields`.
