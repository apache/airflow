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

- A Python Dag with stub TaskHandlers cannot use `retry_policy` on a stub task, since `@task.stub`
  rejects it, including one from `default_args`.
- A Lang SDK Dag has no way to declare a policy.
- A policy written against Python exceptions has nothing to match a TypeScript, Go or Java error
  against. A model-backed policy such as the Common AI provider's [`LLMRetryPolicy`][llm-prompt]
  needs only the error text, so it can work once the error reaches Python.
- No SDK has a public error that fails the task without retrying, as Python's
  `AirflowFailException` does.

This ADR fixes the contract every SDK shares. Each SDK records its own spelling in its own ADR:
[TypeScript](../../../ts-sdk/adr/0007-retry-policy-authoring-interface.md),
[Go](../../../go-sdk/adr/0013-retry-policy-authoring-interface.md) and
[Java](../../../java-sdk/adr/0007-retry-policy-authoring-interface.md). It builds on
[ADR-0019][adr-0019], still in review, for the `python` module of Python references.

## Decision

1. **A Lang SDK Dag's policy is an SDK policy or a Python reference.** An SDK policy is a function
   or one of the SDK's built-in rule and chain policies, and runs in the runtime on the thrown
   error. A Python reference is `retryPolicyRef(path, kwargs)` from ADR-0019's `python` module, and
   runs in the Python sidecar. `path` names a `RetryPolicy` subclass or a function returning one,
   which the sidecar calls with `kwargs`, or a module-level `RetryPolicy` instance, which takes no
   `kwargs`. `kwargs` is plain JSON, so a policy that takes Python objects, such as
   `ClassifierRetryPolicy`'s `categories`, needs a factory function in the deployment's Python
   environment. The sidecar reads the connections and variables a policy asks for, such as
   `LLMRetryPolicy`'s `llm_conn_id`. A retry reference runs while the runtime waits for its
   decision, so it runs in the per-task Python sidecar, which already handles the task's other
   Python work.
2. **The decision has the same four actions as Python.** `retry` (optional delay), `fail`,
   `reschedule` (optional delay, with `max_reschedules`, `reschedule_timeout` or both) and
   `default`, under the rules of [`RetryAction`][retryaction]: `retry` cannot extend `retries`, and
   a `reschedule` past its bound falls back to the standard retry logic. The reason then follows
   Python, `Reschedule limit reached (max_reschedules=<n>)` or `Reschedule limit reached
   (reschedule_timeout=<timeout>)`, plus the decision's own reason after a colon. Like Python, the
   runtime checks `max_reschedules` first and spells the timeout as `str(timedelta)` does, such as
   `1:00:00` or `2 days, 0:30:00`.

   Each SDK's builders reject at build time what Python's constructors reject, such as a
   `reschedule` with no bound or a chain with no policies, and also a negative delay. A valid
   decision has one of the four actions, a finite delay of at least 0 only on `retry` or
   `reschedule`, and the two bounds only on `reschedule`. Any action may carry a reason, as Python's
   `RetryDecision` allows, so a `default` from the supervisor can say why, such as `LLMRetryPolicy:
   retry policy timed out` in a chain's trail. The builders offer a reason only on `retry`, `fail`
   and `reschedule`, as Python's do.
3. **A policy can be set on a task or on the Dag.** A Dag-level policy applies to every task that
   sets no policy, as `default_args["retry_policy"]` does in Python. A task's own policy replaces
   the Dag's, and the two never merge. The SDK picks each task's policy when it builds the Dag, and
   the runtime uses that policy on failure. A task opts out of the Dag's policy with an explicit
   none policy, where Python passes `retry_policy=None`, since an unset field and `null` or `nil`
   look the same in the SDKs. The none policy is accepted only on a task. The SDK writes
   `has_retry_policy` on each task that ends up with a policy, and no other serialized field. Each
   SDK adds the policy field to its authoring specs by hand and leaves the generated
   `has_retry_policy` out, so an author cannot set the flag.
4. **Rule and chain policies match Python's.** Rules are tried in order and the first match wins. A
   matched rule with no reason gives `Matched rule for <type>`, where `<type>` is the error's first
   `error_types` entry (decision 7). A chain asks its policies in order, and the first decision
   other than `default` wins. A policy that throws counts as `default`. The winning reason uses
   [`ChainRetryPolicy`][chainretrypolicy]'s format, and every SDK names policies the same way in it:
   `RetryRules`, `RetryChain`, `RetryPolicyFunc`, or the last path segment of a Python reference,
   such as `LLMRetryPolicy`. A chain can mix SDK policies and Python references, and each reference
   costs one round trip to the sidecar.
5. **Every SDK gets a fail-fast error.** A task that throws it fails without consulting the policy
   and without using its remaining retries, as `AirflowFailException` does in Python.
6. **The runtime evaluates the policy and builds the final message.** It asks the policy for any
   error from the task's code, its operator or its argument resolution, and for a Go panic it
   recovers. A missing task keeps its `removed` state, and a task loop gate's failure keeps
   [ADR-0017](0017-task-loops-across-lang-sdks.md)'s no-retry rule. The runtime applies the decision
   as Python's `_handle_current_task_failed` does (see Flows):
   - `retry` sends `RetryTask` with the delay when `ti_context.should_retry` is set, and otherwise
     `TaskState(failed)`, both with the reason.
   - `fail` sends `TaskState(failed)` with the reason.
   - `reschedule` checks `max_reschedules` against `ti_context.task_reschedule_count` and
     `reschedule_timeout` against the try's first reschedule date, as Python's
     [`get_first_reschedule_date`][first-reschedule] does. That date is
     `ti_context.first_task_reschedule_start_date`, or, from a server that does not send it, the
     `GetTaskRescheduleStartDate` reply for try `max_tries - retries + 1`. No lookup is needed
     before the first reschedule. No date means no timeout bound is reached, as in Python. A failed
     lookup is logged and gives `default`, where Python would raise. Within its bounds, the runtime
     sends `RescheduleTask` at now plus the delay, or plus the task's `retry_delay` when the
     decision has none.
   - `default` applies the standard logic, and logs the decision's reason, if any, without sending
     it.

   `retries` and `retry_delay` come from the serialized task. When the task has none, the runtime
   uses `[core] default_task_retries` and `[core] default_task_retry_delay`, which the coordinator
   passes as `AIRFLOW__CORE__DEFAULT_TASK_RETRIES` and `AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY` in
   seconds, as it passes `AIRFLOW__OPERATORS__DEFAULT_DEFERRABLE` today.

   Only a policy's decision or a reschedule bound sets `retry_reason`. The task's error or a panic
   value goes to the task log only.

   Everything after the task code returns, including the policy call and every request to the
   supervisor, runs under a context that the task's SIGTERM does not cancel. So a Go task cancelled
   at `execution_timeout` can still evaluate its policy until SIGKILL. Go's `RetryContext` carries
   that context.
7. **A Python reference sees the error as `LangSdkTaskError`.** The runtime sends the error's
   `language`, `error_types`, `message` and `stack`. The sidecar builds an
   `airflow.sdk.exceptions.LangSdkTaskError` from them, with `str(exc)` set to `"<error_types[0]>:
   <message>"` and the stack added with `add_note()`, so `traceback.format_exception` prints it. A
   custom Python policy can read `language` and `error_types`. `error_types` lists the error's type
   first, then what the language's own matching would also accept:
   - TypeScript: the prototype chain, by `constructor.name`, such as `["RateLimitError",
     "HttpError", "Error"]`. A class with an empty name is skipped.
   - Java: the superclass chain, by fully qualified name, such as
     `["java.net.SocketTimeoutException", "java.io.InterruptedIOException", "java.io.IOException",
     "java.lang.Exception", "java.lang.Throwable"]`. Interfaces are left out.
   - Go: the type of each error that `errors.As` walks, in its depth-first order through `Unwrap`
     and every branch of a joined error, as the package path and type name, such as
     `["*net/url.Error", "*net.OpError"]`.
8. **A Python reference gets the context of its task instance and Dag run.** The sidecar has no
   Python task to render a template context from, so it builds `ti`, `dag_run`, `run_id`,
   `logical_date`, `ds`, `ts` and their variants, `data_interval_start`, `data_interval_end`, `var`
   and `conn` from the task instance and Dag run. The context has no `task`, `dag` or `params`.
   Every policy gets the task instance's `try_number`, which starts at 1, and
   `ti_context.max_tries`, as in Python's `_evaluate_retry_policy`, and the runtime puts them in
   each SDK's `RetryContext`. For a Python reference, the supervisor sends the task instance, its
   Dag run and `max_tries` in `SidecarEvaluateRetryPolicy` (Schemas), unmasked, as a Python policy's
   context has them. With no Dag, the sidecar cannot tell whether another task is mapped, so a
   policy's `ti.xcom_pull(task_ids=...)` must pass an integer in `map_indexes`.
9. **A stub TaskHandler gets no retry policy for now.** `@task.stub` rejects a stub task's own
   `retry_policy`, which fails the import, and drops one from `default_args` with a warning, the
   rule [ADR-0020][adr-0020] sets for callbacks and `email`. A TaskHandler cannot declare a policy
   either, and the Language SDKs docs state the limitation. Rejected alternatives says why.
10. **Evaluation errors fall back to `default`.** A policy that throws, a sidecar that is not
    running, fails or passes its deadline (decision 12) all give `default`, with the cause in the
    task log. This is what Python's
    [`_evaluate_retry_policy`][evaluate] does when a policy raises. Failing the task instead would
    let an outage of the policy's own dependency, such as a model endpoint, use up the task's
    retries.

    The runtime checks every decision against decision 2's rules, since a TypeScript object or a Go
    struct can skip the builders. A value that fails the check, or is not a decision, gives
    `default`. A chain's trail records:
    - `invalid decision` for such a value, as `ChainRetryPolicy` does;
    - `<name>: raised <type>` for a policy that throws, with `<type>` computed as in decision 7;
    - `<name>: <reason>` for a Python reference's `default` that has a reason;
    - `<name>: retry policy request failed` for a Python reference whose request fails.

    The sidecar drops a delay from a `fail` or `default`, which Python ignores, and raises a
    negative delay to 0, when Python would run the retry, so a valid Python decision always passes
    the check.
11. **The supervisor masks secrets in both directions.** It knows every secret the task used, from
    the connections and variables it served and every `MaskSecret` the runtime sent, while the
    sidecar knows only what it fetched itself. So it masks the error's `message` and `stack` before
    it sends `SidecarEvaluateRetryPolicy`, and the reply's `reason`, as it masks a loop gate's
    reason today. It also masks the `retry_reason` of the runtime's `TaskState` and `RetryTask`,
    since an SDK policy's reason never passes the sidecar, then cuts it to its first 500 Unicode
    code points, as Python does. So a model gets no secret registered with the supervisor, even with
    `redact_exception=False`, and the policy's own masking still runs.
12. **Evaluation has its own timeout.** The sidecar runs each `SidecarEvaluateRetryPolicy` under a
    new `[sdk] retry_policy_timeout`, 60 seconds by default, separate from ADR-0020's `[sdk]
    sidecar_hook_timeout`, since one policy call can make several model calls, such as a
    `ClassifierRetryPolicy` that falls back to an `LLMRetryPolicy`. When the call passes it, the
    sidecar logs it, replies `default` with the reason `retry policy timed out`, and keeps running.

    For this call, ADR-0019's per-call timeout in the supervisor becomes `retry_policy_timeout` plus
    a few seconds, as ADR-0020 lengthens it for hooks, so the sidecar's own timeout fires first.
    When the longer timeout passes, the sidecar is stuck, such as in native code, so the supervisor
    restarts it and replies `default` with the same reason. ADR-0019's rule that a sidecar timeout
    fails the task does not apply to this call. The restarted sidecar builds the policy again on its
    next request.

    Both timeouts count from when the sidecar gets the call. A request can wait before that, behind
    an XCom upload that hangs or a sidecar that does not start, so the supervisor also replies
    `default`, with the same reason, `retry_policy_timeout` plus 60 seconds after the request.

    When `execution_timeout` would kill the task before the policy replies, the supervisor replies
    `default` with the reason `retry policy cut short by execution_timeout` a few seconds before its
    next SIGTERM or SIGKILL, so the runtime can still send a final state. Other kills do not use
    this cap.
13. **Each SDK exports its retry API from its root.** A Dag author imports the policy and decision
    types, the rule and chain builders, and the fail-fast error from the SDK's main module, as for
    every other authoring type. Their code lives in an internal `retry` module. Python references
    stay in ADR-0019's `python` module.

## Schemas

The supervisor schema adds these models in its next dated version, and each SDK regenerates them,
except `SidecarEvaluateRetryPolicy`. The supervisor sends that one to ADR-0019's per-task Python
sidecar (`coordinators/_sidecar/`), whose models are Python only, so no SDK sees it. The
sidecar's message unions and run loop gain the request, and the supervisor starts the sidecar on
the first `EvaluateRetryPolicy` when it is not running yet, as ADR-0019 does for asset URIs.

```python
class LangSdkError(BaseModel):
    language: str = Field(min_length=1)  # the runtime's own name, such as "typescript"
    # most specific first, at least one entry, no empty names
    error_types: list[Annotated[str, Field(min_length=1)]] = Field(min_length=1)
    message: str
    stack: str | None = None


class PythonRetryPolicyRef(BaseModel):
    path: str
    kwargs: dict[str, JsonValue] = {}


class EvaluateRetryPolicy(BaseModel):  # runtime to supervisor; the reply is RetryDecisionResult
    error: LangSdkError
    ref: PythonRetryPolicyRef
    type: Literal["EvaluateRetryPolicy"] = "EvaluateRetryPolicy"


class SidecarEvaluateRetryPolicy(BaseModel):  # supervisor to sidecar; only error is masked
    error: LangSdkError
    ref: PythonRetryPolicyRef
    max_tries: int  # ti_context.max_tries
    ti: TaskInstance  # execution API models, for the context of decision 8
    dag_run: DagRun
    multi_team: bool = False  # ti_context.multi_team, for the context's macros
    start_date: AwareDatetime  # when the task first started
    timeout_seconds: float  # [sdk] retry_policy_timeout
    type: Literal["SidecarEvaluateRetryPolicy"] = "SidecarEvaluateRetryPolicy"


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
class LangSdkTaskError(Exception):  # not AirflowException, so AirflowException rules skip it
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
    C -- Python reference --> P[EvaluateRetryPolicy to the supervisor, which asks the sidecar]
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
    RS -- start date lookup fails --> STD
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
    RT->>RT: RetryRules: no rule matches, default
    RT->>SV: EvaluateRetryPolicy(error, ref=LLMRetryPolicy, kwargs)
    SV->>HP: SidecarEvaluateRetryPolicy(masked error, ref, max_tries, ti, dag_run)
    HP->>HP: build the policy once per run, evaluate on LangSdkTaskError
    HP-->>SV: RetryDecisionResult(fail, "schema mismatch, not transient")
    SV-->>RT: RetryDecisionResult, with the reason masked
    RT->>SV: TaskState(failed, retry_reason="LLMRetryPolicy: schema mismatch, not transient (after RetryRules: no decision)")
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

A later ADR can add it together with stub task callbacks, since both need a stub task run to
import its Python Dag file, which today only a mapped stub task with `_arg_bindings` does.

**Run each Python reference in its own child process, as ADR-0020 runs callback references.**
Starting a process for every evaluation costs far more than a call to the sidecar.

## Consequences

- The core changes are:
  - `EvaluateRetryPolicy`, `RetryDecisionResult` and their parts in the supervisor schema, which
    each SDK regenerates;
  - `SidecarEvaluateRetryPolicy` beside the Python sidecar's other models, which the supervisor
    sends the sidecar;
  - the supervisor starts the Python sidecar on the first `EvaluateRetryPolicy` when it is not
    running yet, and the sidecar's message unions and run loop handle `SidecarEvaluateRetryPolicy`;
  - the sidecar builds and caches Python references for the run and evaluates them;
  - the supervisor masks the request and the reply, masks and cuts the `retry_reason` of the
    runtime's `TaskState` and `RetryTask`, and applies decision 12's longer per-call timeout and
    `execution_timeout` cap;
  - each coordinator passes `[core] default_task_retries` and `[core] default_task_retry_delay`
    to its runtime;
  - the `[sdk] retry_policy_timeout` setting;
  - `LangSdkTaskError` in the task SDK;
  - `has_retry_policy` in the core serialization schema, so the SDK schemas generated from it carry
    the flag. The schema gets no default, so Python keeps writing `false` on every task.
    `scripts/ci/lang_sdk_serialization/compare.py` drops it from `TASK_KEYS_NOT_COMPARED` and adds
    `has_retry_policy: false` to the defaults `compare_fields` accepts for a missing key, since the
    SDKs write it only on a task with a policy. `test_dags.yaml` gains a task with a `retry_policy`
    key, under a new `retry_policy` feature that `FEATURES`, the `test_dags.yaml` header and
    `KEY_FEATURES` in `test_compare.py` list, and `serialize_python.py` builds it with a policy.
    The core PR appends `-retry_policy` to the `--supports` strings of `check_go_sdk.py` and
    `check_java_sdk.py` and to the Go check's test. It regenerates the SDK fixtures as usual, where
    the new task has no flag until its SDK supports it. Each SDK's PR then enables the feature and
    regenerates its fixture: Go and Java drop the exclusion, and TypeScript adds `retry_policy` to
    `SUPPORTED_FEATURES`;
  - `@task.stub` drops a `retry_policy` from `default_args` with a warning instead of failing the
    import, and the Language SDKs docs' stub task section states the limitation;
  - a note in the Language SDKs docs on the `fallback_rules` limitation below.
- `LLMRetryPolicy` and `ClassifierRetryPolicy` work unchanged on a `LangSdkTaskError`, except
  their `fallback_rules`: only a `RetryRule` that names `LangSdkTaskError`, or `Exception` or
  `BaseException` with the default `match_subclasses=True`, matches a Lang SDK error, and it
  matches every one. A floor that
  tells errors apart for a model outage is an SDK rule policy later in the chain. With
  `include_traceback=True` the model sees the runtime's stack, since it is a note on the exception.
- A Lang SDK task that fails uses the sidecar only when its policy has a Python reference.
- `retry_policy_timeout` must be longer than a policy's own `timeout` times the model calls it can
  make, or a slow model gives `default`. The Language SDKs docs say so.
- The TypeScript and Go runtimes stop a task at `execution_timeout` themselves, so it fails through
  the normal path and its policy runs before the supervisor's SIGTERM, `killed_task_cleanup_time`
  later. A Python reference then gets that window minus a few seconds, so with both defaults at 60
  seconds, `retry_policy_timeout` should be lower. The Java runtime does not stop a task at
  `execution_timeout` yet, so until it does, only a `StoppableTask` reaches its policy, before
  SIGKILL.
- A TypeScript or Go task that fails with no policy decision no longer puts its error in
  `retry_reason`, as for Python and Java tasks; the error stays in the task log.
- Each SDK's `capabilities.yaml` adds a `retry-policy` capability, which goes into the compat matrix
  script and the Language SDKs docs, and marks `up_for_reschedule` supported, through a policy's
  `reschedule` decision.
- An SDK release built on the new supervisor schema needs a worker whose Task SDK knows that schema
  version. An older worker fails the launch, so neither kind of policy runs there.
- `RetryDecisionResult.action` reuses Python's `RetryAction`, so the schema and each SDK's generated
  enum follow it when Python adds an action.

[retrypolicy]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/definitions/retry_policy.py#L151
[retryaction]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/definitions/retry_policy.py#L52
[chainretrypolicy]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/definitions/retry_policy.py#L433
[handle-failed]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L2052
[first-reschedule]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L786
[evaluate]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L1974
[llm-prompt]: https://github.com/apache/airflow/blob/732204be41f30e5de626a63e516464d89eaff49c/providers/common/ai/src/airflow/providers/common/ai/policies/retry.py#L336
[adr-0019]: https://github.com/apache/airflow/pull/77582
[adr-0020]: https://github.com/apache/airflow/pull/77771
