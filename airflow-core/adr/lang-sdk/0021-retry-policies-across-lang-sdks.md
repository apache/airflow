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

# ADR-0021: Retry Policies Across Lang SDKs

## Status

Proposed.

## Context

A Python task's [`retry_policy`][retrypolicy] looks at the exception when the task fails and
returns a decision: retry, fail, reschedule, or apply the standard retry logic. The Python task
runner evaluates it in [`_handle_current_task_failed`][handle-failed], which is the only place a
policy runs.

A Lang SDK task never reaches that code. The supervisor hands the task to the coordinator for its
queue, and the runtime builds the final `RetryTask` or `TaskState` from `ti_context.should_retry`
alone. So:

- A Python Dag with stub TaskHandlers can set `retry_policy` on a stub task, but nothing evaluates
  it. The serializer writes only `has_retry_policy`, which the server uses for nothing but
  [Dag version diffs][version-diff].
- A Lang SDK Dag has no way to declare a policy.
- A policy written against Python exceptions has nothing to match a TypeScript, Go or Java error
  against. A model-backed policy such as the Common AI provider's [`LLMRetryPolicy`][llm-prompt]
  needs only the error text, so it can work once the error reaches Python.
- The TypeScript and Go runtimes put the error message in `retry_reason`
  ([TypeScript][ts-failure], [Go][go-failure]), which the REST API returns as the policy's reason.
  A separate fix makes them leave it empty, as the Java runtime and Python do when no policy
  decides, before the changes of this ADR land.
- No SDK has a public error that fails the task without retrying, as Python's
  `AirflowFailException` does.

This ADR fixes the contract every SDK shares. Each SDK records its own spelling in its own ADR:
[TypeScript](../../../ts-sdk/adr/0007-retry-policy-authoring-interface.md),
[Go](../../../go-sdk/adr/0012-retry-policy-authoring-interface.md) and
[Java](../../../java-sdk/adr/0006-retry-policy-authoring-interface.md). It builds on
[ADR-0019][adr-0019], still in review, for the `python` module of Python references.

## Decision

1. **A Lang SDK Dag's policy is an SDK policy or a Python reference.** An SDK policy is a function,
   or one of the SDK's built-in rule and chain policies, and runs in the runtime on the error the
   task threw. A Python reference is `python.retryPolicyRef(path, kwargs)` from ADR-0019's `python`
   module, and runs in the Python sidecar. `path` names a `RetryPolicy` subclass or a function
   returning a `RetryPolicy`, which the sidecar calls with `kwargs`, or a module-level `RetryPolicy`
   instance, which takes no `kwargs`. `kwargs` is plain JSON, so a policy whose arguments are
   Python objects, such as `ClassifierRetryPolicy`'s `categories`, is built by a factory function
   in the deployment's Python environment. The sidecar reads the connections and variables a
   policy asks for, such as `LLMRetryPolicy`'s `llm_conn_id`, as it does for the XCom backend.
   [ADR-0020][adr-0020] keeps a Lang SDK Dag's task callbacks to SDK functions, but retry policies
   keep Python references, since the Common AI provider's model-backed policies have no SDK
   equivalent.
2. **The decision has the same four actions as Python.** `retry` (optional delay), `fail`,
   `reschedule` (optional delay, with `max_reschedules`, `reschedule_timeout` or both) and
   `default`. Each carries an optional reason. The rules of [`RetryAction`][retryaction] apply
   unchanged: `retry` cannot extend `retries`, and a `reschedule` past its bound falls back to the
   standard retry logic with a reason saying which bound stopped it.
3. **A policy can be set on a task or on the Dag.** A Dag-level policy applies to every task that
   sets none, as `default_args["retry_policy"]` does in Python. The SDK writes `has_retry_policy`
   on each task that ends up with a policy, and adds no other serialized field.
4. **Rule and chain policies match Python's.** A rule pairs a matcher with a decision, rules are
   tried in order, and the first match wins. A chain asks its policies in order and the first
   decision other than `default` wins. A policy that throws counts as `default`. The winning reason
   names the policy that decided and what the earlier ones said, in
   [`ChainRetryPolicy`][chainretrypolicy]'s format. A chain can mix SDK policies and Python
   references in any order, and each Python reference costs one round trip to the sidecar.
5. **Every SDK gets a fail-fast error.** A task that throws it fails without consulting the policy
   and without using its remaining retries, as `AirflowFailException` does in Python.
6. **The runtime evaluates the policy and builds the final message.** The runtime asks the policy
   for any error thrown by the task's code or operator, or while resolving its arguments. It does
   not ask for a missing task, which keeps its `removed` state, or for a task loop gate's failure,
   which keeps [ADR-0017](0017-task-loops-across-lang-sdks.md)'s no-retry rule. It then applies the
   decision as Python's `_handle_current_task_failed` does, shown in the Flows section:
   - `retry` sends `RetryTask` with the delay when `ti_context.should_retry` is set, and otherwise
     `TaskState(failed)`, both carrying the reason.
   - `reschedule` checks `max_reschedules` against `ti_context.task_reschedule_count` and
     `reschedule_timeout` against `GetTaskRescheduleStartDate`, then sends `RescheduleTask`.
   - `fail` sends `TaskState(failed)` with the reason.
   - `default` keeps today's behavior.
7. **A Python reference sees the error as `LangSdkTaskError`.** The runtime sends the error's
   `language`, `error_types`, `message` and `stack`. The sidecar builds one
   `airflow.sdk.exceptions.LangSdkTaskError` from them, with `str(exc)` set to
   `"<error_types[0]>: <message>"` and the stack added as a note with `add_note()`, so
   `traceback.format_exception` prints it. A custom Python policy can read `language` and
   `error_types`. `error_types` lists the error's type first and then what the language's own
   matching would also accept:
   - TypeScript: the prototype chain, by `constructor.name`, such as
     `["RateLimitError", "HttpError", "Error"]`.
   - Java: the superclass chain, by fully qualified name, such as
     `["java.net.SocketTimeoutException", "java.io.InterruptedIOException", "java.io.IOException",
     "java.lang.Exception", "java.lang.Throwable"]`.
   - Go: the type of each error on the `errors.Unwrap` chain, which is what `errors.As` walks, as
     the package path and type name, such as `["*net/url.Error", "*net.OpError"]`.
8. **A Python reference gets the context of its task instance and Dag run.** The sidecar has no
   Python task to render a template context from. It builds `ti`, `dag_run`, `run_id`,
   `logical_date`, `ds`, `ts` and their variants, `data_interval_start`, `data_interval_end`, `var`
   and `conn` from the task instance and Dag run. The context has no `task`, `dag` or `params`.
9. **A stub TaskHandler gets no retry policy for now.** A stub task's `retry_policy` keeps today's
   behavior: nothing evaluates it, and `retries` and `retry_delay` apply. The SDKs give a
   TaskHandler no way to declare a policy either. The Dag processor adds a Dag warning of a new
   `DagWarningType`, `unsupported stub option`, for a stub task whose serialized task has
   `has_retry_policy`, and the Language SDKs docs state the limitation. The Rejected alternatives
   section says why.
10. **Evaluation errors fall back to `default`.** A policy that throws, a sidecar that is not
    running, fails, or passes its deadline (decision 12), and a supervisor that does not know
    `EvaluateRetryPolicy` all give `default`, with the cause in the task log. This is what Python's
    [`_evaluate_retry_policy`][evaluate] does when a policy raises. Failing the task instead would
    let an outage of a policy's own dependency, such as a model endpoint, use up a task's retries.
11. **The supervisor masks secrets in both directions.** It holds every secret the task used: it
    masks connection and variable values when it serves them, and registers every `MaskSecret` the
    runtime sends. The sidecar knows only what it fetched itself. So the supervisor masks the
    error's `message` and `stack` before it forwards `EvaluateRetryPolicy`, and the decision's
    `reason` before it returns `RetryDecisionResult`, as it masks a loop gate's reason today. A
    secret does not reach a model even when the policy sets `redact_exception=False`, and the
    policy's own masking still runs in the sidecar.
12. **Evaluation has its own timeout, which the supervisor owns.** The sidecar runs each
    `EvaluateRetryPolicy` under a new `[sdk] retry_policy_timeout`, 60 seconds by default, separate
    from ADR-0020's `[sdk] sidecar_hook_timeout` for listener hooks. A policy call is network bound
    and can make several model calls, such as a `ClassifierRetryPolicy` that falls back to an
    `LLMRetryPolicy`. The supervisor waits until `retry_policy_timeout` plus a few seconds have
    passed, or until a few seconds before its next `execution_timeout` signal, whichever comes
    first. That signal is SIGTERM `[core] killed_task_cleanup_time` after `execution_timeout`, or
    SIGKILL once SIGTERM is sent. When the wait ends, the supervisor restarts the sidecar and
    replies `default` with the reason `retry policy timed out`, so ADR-0019's rule that a sidecar
    timeout fails the task does not apply to this call. The runtime has no timeout of its own for
    this request, since the supervisor always replies. Without the cap, a kill during evaluation
    would end the task with the state inferred from its exit code, and no reason.
13. **Each SDK exports its retry API from its root.** A Dag author imports the policy and decision
    types, the rule and chain builders, and the fail-fast error from the SDK's main module, as for
    every other authoring type. The SDK keeps their code in an internal `retry` module and
    re-exports them, so authors get no new namespace. Python references stay in ADR-0019's
    `python` module.

## Schemas

The supervisor schema adds these models in its next dated version, and each SDK regenerates them.

```python
class LangSdkError(BaseModel):
    language: Literal["typescript", "go", "java"]
    error_types: list[str]  # most specific first, at least one entry
    message: str
    stack: str | None = None


class PythonRetryPolicyRef(BaseModel):
    path: str
    kwargs: dict[str, JsonValue] = {}


class EvaluateRetryPolicy(BaseModel):  # runtime to supervisor; the reply is RetryDecisionResult
    error: LangSdkError
    ref: PythonRetryPolicyRef
    type: Literal["EvaluateRetryPolicy"] = "EvaluateRetryPolicy"


class RetryDecisionResult(BaseModel):
    action: RetryAction  # airflow.sdk.definitions.retry_policy.RetryAction
    retry_delay_seconds: float | None = None
    reason: str | None = None
    max_reschedules: int | None = None
    reschedule_timeout_seconds: float | None = None
    type: Literal["RetryDecisionResult"] = "RetryDecisionResult"
```

The task SDK adds:

```python
# airflow.sdk.exceptions
class LangSdkTaskError(AirflowException):
    language: str
    error_types: list[str]
```

## Flows

How a runtime handles a failed task:

```mermaid
flowchart TD
    A[Task code throws] --> B{SDK fail-fast error?}
    B -- yes --> F0[TaskState failed]
    B -- no --> C{Policy?}
    C -- none --> STD
    C -- SDK policy --> N[Evaluate in the runtime on the thrown error]
    C -- Python reference --> P[EvaluateRetryPolicy through the supervisor to the sidecar]
    N -- throws --> STD
    P -- error or timeout --> STD
    N --> D{action}
    P --> D
    D -- fail --> F1[TaskState failed, retry_reason]
    D -- retry --> R{should_retry?}
    R -- yes --> RT[RetryTask, retry_delay_seconds, retry_reason]
    R -- no --> F1
    D -- reschedule --> RS{Within max_reschedules and reschedule_timeout?}
    RS -- yes --> RST[RescheduleTask at now + delay]
    RS -- no --> STD2[Standard logic, retry_reason names the bound]
    D -- default --> STD
    STD[Standard logic] --> R2{should_retry?}
    R2 -- yes --> RT2[RetryTask]
    R2 -- no --> F2[TaskState failed]
```

A task whose policy chains an SDK rule policy and `LLMRetryPolicy`:

```mermaid
sequenceDiagram
    participant RT as Runtime
    participant SV as Supervisor
    participant HP as Python sidecar
    RT->>RT: task throws UpstreamError
    RT->>RT: rule policy: no rule matches, default
    RT->>SV: EvaluateRetryPolicy(error, ref=LLMRetryPolicy, kwargs)
    SV->>HP: forward with the error masked, plus the task instance and Dag run
    HP->>HP: build the policy once per run, evaluate on LangSdkTaskError
    HP-->>SV: RetryDecisionResult(fail, "schema mismatch, not transient")
    SV-->>RT: RetryDecisionResult, with the reason masked
    RT->>SV: TaskState(failed, retry_reason="LLMRetryPolicy: schema mismatch, not transient (after rules: no decision)")
```

## Rejected alternatives

**Evaluate a stub task's Python `retry_policy` in the sidecar.** On a stub task's failure the
runtime would send the error to the sidecar, which would load the Python Dag, find the stub task
and call its `retry_policy` on a `LangSdkTaskError`. It is rejected for now:

- `ExceptionRetryPolicy` rules name Python exception classes, so a stub task's rules would need a
  new way to match a foreign error by its type name. Type names are not unique across TypeScript
  packages, and a Go sentinel error such as `context.DeadlineExceeded` has no type of its own.
- The sidecar would load the Python Dag on every stub task run, a load ADR-0020 also leaves out for
  stub task callbacks.
- The policy would be written in Python while the code it judges is in another language, by
  another author, so a rule can drift from the errors the handler throws.

A later ADR can add it, together with stub task callbacks, once a stub task run loads its Python
Dag.

## Consequences

- The core changes are:
  - `EvaluateRetryPolicy`, `RetryDecisionResult` and their parts in the supervisor schema, which
    each SDK regenerates, and the supervisor forwards the request to the sidecar;
  - the sidecar builds and caches Python references for the run and evaluates them;
  - the supervisor masks the request and the reply, and owns the evaluation deadline of decision 12;
  - the `[sdk] retry_policy_timeout` setting;
  - `LangSdkTaskError` in the task SDK;
  - `has_retry_policy` in the core serialization schema, so the SDK schemas generated from it carry
    the flag;
  - the `unsupported stub option` Dag warning, and a note in the Language SDKs docs' stub task
    section, which today says a stub task supports every task-level feature.
- `LLMRetryPolicy` and `ClassifierRetryPolicy` work unchanged on a `LangSdkTaskError`. With
  `include_traceback=True` the model sees the runtime's stack, since it is a note on the exception.
- A Lang SDK task that fails uses the sidecar only when its policy has a Python reference.
- `retry_policy_timeout` must be longer than a policy's own `timeout` times the model calls it can
  make, or the policy always gives `default`. The Language SDKs docs say so.
- No runtime stops a task at `execution_timeout` itself; the supervisor's SIGTERM does. A Go task
  cancelled by SIGTERM fails through the normal path, so its policy runs, with SIGKILL as the
  deadline. A TypeScript or Java task is killed and gets the state inferred from its exit code, as
  today, so its policy does not see an `execution_timeout`.
- Each SDK's `capabilities.yaml` adds a `retry-policy` capability, which goes into the compat
  matrix script and the Language SDKs docs.
- An older supervisor rejects `EvaluateRetryPolicy`, so a Python reference falls back to `default`
  there, and SDK policies still work.
- `RetryDecisionResult.action` reuses Python's `RetryAction`, so the schema and each SDK's generated
  enum follow it when Python adds an action.

[retrypolicy]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/definitions/retry_policy.py#L151
[retryaction]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/definitions/retry_policy.py#L52
[chainretrypolicy]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/definitions/retry_policy.py#L433
[handle-failed]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L2052
[evaluate]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L1974
[version-diff]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/airflow-core/src/airflow/serialization/dag_version_diff.py#L231
[llm-prompt]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/providers/common/ai/src/airflow/providers/common/ai/policies/retry.py#L336
[ts-failure]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/ts-sdk/src/coordinator/runtime.ts#L542
[go-failure]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/go-sdk/pkg/execution/task_runner.go#L162
[adr-0019]: https://github.com/apache/airflow/pull/77582
[adr-0020]: https://github.com/apache/airflow/pull/77771
