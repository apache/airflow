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

- A Python Dag with a stub TaskHandler can set `retry_policy` on the stub task, but nothing
  evaluates it. The serializer writes only `has_retry_policy`, which the server uses for nothing
  but [Dag version diffs][version-diff].
- A Lang SDK Dag has no way to declare a policy.
- A policy written against Python exceptions has nothing to match a TypeScript, Go or Java error
  against. A model-backed policy such as the Common AI provider's [`LLMRetryPolicy`][llm-prompt]
  needs only the error text, so it could work if the error reached Python.
- The TypeScript and Go runtimes put the error message in `retry_reason`
  ([TypeScript][ts-failure], [Go][go-failure]), while the Java runtime leaves it empty. In Python,
  `retry_reason` holds only the policy's reason, and the UI shows it as such.
- No SDK has a public error that fails the task without retrying, as Python's
  `AirflowFailException` does.

This ADR fixes the contract every SDK shares. Each SDK records its own spelling in its own ADR:
[TypeScript](../../../ts-sdk/adr/0007-retry-policy-authoring-interface.md),
[Go](../../../go-sdk/adr/0012-retry-policy-authoring-interface.md) and
[Java](../../../java-sdk/adr/0006-retry-policy-authoring-interface.md). It builds on two ADRs
still in review: [ADR-0019][adr-0019] (the `python` module of Python references) and
[ADR-0020][adr-0020] (the per-run Python sidecar for stub TaskHandlers, and the `error` field on
`TaskState` and `RetryTask`).

## Decision

1. **A policy is an SDK policy or a Python reference.** An SDK policy is a function, or one of the
   SDK's built-in rule and chain policies, and runs in the runtime on the error the task threw. A
   Python reference is `python.retryPolicyRef(path, kwargs)` from ADR-0019's `python` module, and
   runs in the Python sidecar. `path` names a `RetryPolicy` subclass or a function returning a
   `RetryPolicy`, which the sidecar calls with `kwargs`, or a module-level `RetryPolicy` instance,
   which takes no `kwargs`. `kwargs` is plain JSON, so a policy whose arguments are Python objects,
   such as `ClassifierRetryPolicy`'s `categories`, is built by a factory function in the
   deployment's Python environment.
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
   not ask for a missing TaskHandler, which keeps its `removed` state, or for a task loop gate's
   failure, which keeps [ADR-0017](0017-task-loops-across-lang-sdks.md)'s no-retry rule. It then
   applies the decision as Python's `_handle_current_task_failed` does, shown in the Flows section:
   - `retry` sends `RetryTask` with the delay when `ti_context.should_retry` is set, and otherwise
     `TaskState(failed)`, both carrying the reason.
   - `reschedule` checks `max_reschedules` against `ti_context.task_reschedule_count` and
     `reschedule_timeout` against `GetTaskRescheduleStartDate`, then sends `RescheduleTask`.
   - `fail` sends `TaskState(failed)` with the reason.
   - `default` keeps today's behavior.
7. **A Python policy sees the error as `LangSdkTaskError`.** The runtime sends the error's
   `language`, `error_types`, `message` and `stack`. The sidecar builds one
   `airflow.sdk.exceptions.LangSdkTaskError` from them, with `str(exc)` set to
   `"<error_types[0]>: <message>"` and the stack added as a note with `add_note()`, so
   `traceback.format_exception` prints it. `error_types` lists the error's type first and then
   what the language's own matching would also accept:
   - TypeScript: the prototype chain, by `constructor.name`, such as
     `["RateLimitError", "HttpError", "Error"]`.
   - Java: the superclass chain, by fully qualified name, such as
     `["java.net.SocketTimeoutException", "java.io.InterruptedIOException", "java.io.IOException",
     "java.lang.Exception", "java.lang.Throwable"]`.
   - Go: the type of each error on the `errors.Unwrap` chain, which is what `errors.As` walks, as
     the package path and type name, such as `["*net/url.Error", "*net.OpError"]`.
8. **`ExceptionSpec` gains a `LangSdkErrorType` kind.** `RetryRule(exception=...)` takes
   `LangSdkErrorType(name, language=None)` beside an exception class and a dotted path, alone or in
   a list. It matches only a `LangSdkTaskError`, whose `language` must equal `language` when that is
   set. With `match_subclasses=True` it matches when `name` is anywhere in `error_types`, and with
   `False` only when it equals `error_types[0]`. A Python exception class or dotted path never
   matches a `LangSdkTaskError`, unless the class is `LangSdkTaskError` or a parent of it.
9. **A stub TaskHandler's policy stays in the Python Dag.** A stub task's `retry_policy` is a task
   attribute, like `retries`. The SDKs give a TaskHandler no way to declare a policy, and reject
   one at registration. On a failure the runtime sends `EvaluateRetryPolicy` with no `ref`. The
   sidecar evaluates the stub task's `retry_policy` from the Python Dag that ADR-0020 decision 6
   already loads, with the full template context, and returns `default` when the task has none.
   The runtime always asks, since it cannot see the Python Dag. The SDK's fail-fast error still
   skips the request.
10. **Evaluation errors fall back to `default`.** A policy that throws, a sidecar that is not
    running, fails, or times out under ADR-0020's `[sdk] sidecar_hook_timeout`, and a supervisor
    that does not know `EvaluateRetryPolicy` all give `default`, with the cause in the task log.
    This is what Python's [`_evaluate_retry_policy`][evaluate] does when a policy raises. Failing
    the task instead would let an outage of a policy's own dependency, such as a model endpoint, use
    up a task's retries.
11. **`retry_reason` carries only the policy's reason.** The TypeScript and Go runtimes stop
    copying the error message into it. The message goes into ADR-0020's `error` field. With no
    policy, or with a `default` decision, `retry_reason` is empty, as in Python.
12. **A Python reference in a Lang SDK Dag gets the reference context.** The sidecar has no Python
    task to render a template context from, so it passes the context that ADR-0020 decision 7 gives
    a Python callback reference.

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
    ref: PythonRetryPolicyRef | None = None  # None: the stub task's own retry_policy
    type: Literal["EvaluateRetryPolicy"] = "EvaluateRetryPolicy"


class RetryDecisionResult(BaseModel):
    action: Literal["default", "retry", "fail", "reschedule"]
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


# airflow.sdk.definitions.retry_policy
@dataclass(frozen=True)
class LangSdkErrorType:
    name: str
    language: Literal["typescript", "go", "java"] | None = None


ExceptionSpec = type[BaseException] | str | LangSdkErrorType
```

`RetryRule.serialize` writes a `LangSdkErrorType` as `{"lang_sdk_error_type": name, "language":
language}`, and `deserialize` reads it back.

## Flows

How a runtime handles a failed task:

```mermaid
flowchart TD
    A[Task code throws] --> B{SDK fail-fast error?}
    B -- yes --> F0[TaskState failed]
    B -- no --> C{Policy?}
    C -- none --> STD
    C -- SDK policy --> N[Evaluate in the runtime on the thrown error]
    C -- Python reference, or stub task --> P[EvaluateRetryPolicy through the supervisor to the sidecar]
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

A stub TaskHandler whose Python Dag sets a policy:

```mermaid
sequenceDiagram
    participant RT as Runtime
    participant SV as Supervisor
    participant HP as Python sidecar
    RT->>RT: handler throws RateLimitError
    RT->>SV: EvaluateRetryPolicy(error, ref=None)
    SV->>HP: forward, with the task instance and Dag run
    HP->>HP: stub task from the Python Dag of ADR-0020 decision 6
    HP->>HP: task.retry_policy.evaluate(LangSdkTaskError, try_number, max_tries, context)
    HP-->>SV: RetryDecisionResult(retry, 60, "rate limited")
    SV-->>RT: RetryDecisionResult
    RT->>SV: RetryTask(retry_delay_seconds=60, retry_reason, error)
```

A Lang SDK Dag whose task chains an SDK rule policy and `LLMRetryPolicy`:

```mermaid
sequenceDiagram
    participant RT as Runtime
    participant SV as Supervisor
    participant HP as Python sidecar
    RT->>RT: task throws UpstreamError
    RT->>RT: rule policy: no rule matches, default
    RT->>SV: EvaluateRetryPolicy(error, ref=LLMRetryPolicy, kwargs)
    SV->>HP: forward, with the task instance and Dag run
    HP->>HP: build the policy once per run, evaluate on LangSdkTaskError
    HP-->>SV: RetryDecisionResult(fail, "schema mismatch, not transient")
    SV-->>RT: RetryDecisionResult
    RT->>SV: TaskState(failed, retry_reason="LLMRetryPolicy: schema mismatch, not transient (after rules: no decision)", error)
```

A Python Dag that matches TypeScript errors:

```python
from datetime import timedelta

from airflow.providers.common.ai.policies.retry import LLMRetryPolicy
from airflow.sdk import dag, task
from airflow.sdk.definitions.retry_policy import (
    ChainRetryPolicy,
    ExceptionRetryPolicy,
    LangSdkErrorType,
    RetryAction,
    RetryRule,
)

ts_errors = ExceptionRetryPolicy(
    rules=[
        RetryRule(exception=LangSdkErrorType("AuthError"), action=RetryAction.FAIL),
        RetryRule(
            exception=[LangSdkErrorType("RateLimitError"), LangSdkErrorType("TimeoutError")],
            retry_delay=timedelta(minutes=1),
        ),
        RetryRule(
            exception=LangSdkErrorType("ClusterBusyError"),
            action=RetryAction.RESCHEDULE,
            retry_delay=timedelta(minutes=5),
            max_reschedules=12,
        ),
    ]
)


@dag(default_args={"retry_policy": ts_errors})
def orders_sync():
    @task.stub(
        queue="typescript",
        retries=5,
        retry_policy=ChainRetryPolicy(
            [ts_errors, LLMRetryPolicy(llm_conn_id="pydanticai_default", include_traceback=True)]
        ),
    )
    def fetch_orders(): ...

    fetch_orders()


orders_sync()
```

## Consequences

- The core changes are:
  - `EvaluateRetryPolicy`, `RetryDecisionResult` and their parts in the supervisor schema, which
    each SDK regenerates, and the supervisor forwards the request to the sidecar;
  - the sidecar evaluates a stub task's `retry_policy` and builds and caches Python references for
    the run;
  - `LangSdkTaskError`, `LangSdkErrorType`, and `RetryRule` matching and serialization for it;
  - `has_retry_policy` in the core serialization schema, so the SDK schemas generated from it carry
    the flag.
- `LLMRetryPolicy` and `ClassifierRetryPolicy` work unchanged on a `LangSdkTaskError`. With
  `include_traceback=True` the model sees the runtime's stack, since it is a note on the exception.
- A Python Dag author matches a stub TaskHandler's errors by type name. Type names are not unique
  across packages in TypeScript, and a Go sentinel error such as `context.DeadlineExceeded` has no
  type of its own. Rules that need either belong in an SDK policy, which matches on the language's
  own types and values.
- A Lang SDK task that fails starts or uses the sidecar only when its policy has a Python
  reference, or when it is a stub task, whose run already has a sidecar under ADR-0020.
- Each SDK's `capabilities.yaml` adds a `retry-policy` capability, which goes into the compat
  matrix script and the Language SDKs docs.
- An older supervisor rejects `EvaluateRetryPolicy`, so a Python reference or a stub task's policy
  falls back to `default` there, and SDK policies still work.
- Until ADR-0020's `error` field lands, a runtime that stops filling `retry_reason` leaves the
  error message only in the task log.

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
