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

# 13. Retry policy authoring interface

Date: 2026-12-01

## Status

Proposed.

## Context

The shared contract for retry policies is in
[`airflow-core/adr/lang-sdk/0021`](../../airflow-core/adr/lang-sdk/0021-retry-policies-across-lang-sdks.md).
This ADR records the Go spelling of it. The `python` package comes from core ADR-0019.

Go matches errors in two ways. `errors.As` matches by type anywhere on the wrap chain, like
Python's `isinstance`. `errors.Is` matches by value, for sentinel errors such as
`context.DeadlineExceeded`, `io.EOF` and `os.ErrNotExist`, many of which have no exported type.
Python has no equivalent of the second, but a Go rule policy needs both.

## Decision

1. **`RetryPolicy` is a `DagSpec` and `TaskSpec` field.** On `DagSpec` it applies to every task that
   sets no policy. The serializer sets `has_retry_policy` on each task that ends up with a policy,
   and the generated `TaskSpec` has no `HasRetryPolicy` field. `RetryPolicy` is a hand-written field
   and `has_retry_policy` is on the generator's exclusion list, the rule ADR-0008 sets for such
   fields. A `nil` field means unset, so `airflow.RetryNone()` on a `TaskSpec` opts the task out of
   the Dag's policy (core ADR-0021 decision 3). `airflow.Dag` and `airflow.RetryChain` panic on it.
   `DagRef.If` and `DagRef.Switch` take the same `TaskSpec`, so a condition or switch task sets its
   policy the same way.
2. **Everything is exported from the `airflow` package.** The code lives in an internal
   `internal/retry` package, and `airflow` re-exports it with type aliases and thin wrapper
   functions (core ADR-0021 decision 13). The exported names carry a `Retry` or `Decide` prefix,
   since they share the `airflow` namespace with the rest of the SDK.
3. **`airflow.RetryPolicy` is a sealed interface.** An `airflow.RetryPolicyFunc`,
   `airflow.RetryRules`, `airflow.RetryChain` and `python.RetryPolicyRef` implement it.

   The SDK builds the Go policies only. `python.RetryPolicyRef` needs the `python` package of core
   ADR-0019 and the Python sidecar's evaluation of a reference, and neither exists, so a Go Dag's
   policy is Go code.
4. **A decision is an `airflow.RetryDecision` value.** `airflow.DecideRetry`, `DecideFail`,
   `DecideReschedule` and `DecideDefault` build one. Delays are `time.Duration`. `Delay` is a
   pointer, since a zero delay is a valid immediate retry. `MaxReschedules` and
   `RescheduleTimeout` are plain values where zero means unset, since Python rejects zero for both
   (at least one reschedule, and a positive timeout). `DecideReschedule` panics when both are zero
   or either is negative, and `WithRetryDelay` panics on a negative duration, since a Dag that
   builds such a decision is a programming error. `DecideDefault` takes no reason, and the
   runtime sets `Reason` on a `default` from a Python reference's reply (core ADR-0021 decision 2).
5. **`airflow.RetryOn[T]` and `airflow.RetryOnIs` build rules.** `RetryOn[T]` matches when
   `errors.As` finds a `T` on the error's chain. `RetryOnIs` matches when `errors.Is(err, target)`
   is true. `airflow.RetryOtherwise` matches any error, so it goes last. `airflow.RetryRules`
   tries rules in order, and returns `DecideDefault()` when none matches.
6. **`airflow.RetryChain` composes policies.** It panics when it gets none. The first decision
   other than `default` wins. `RetryChain` recovers a panic in each member, which counts as
   `default`, so the next member is still asked, as core ADR-0021 decision 4 says for a policy
   that throws. The runtime also recovers a panic in a policy that is not in a chain.
   The context that `RetryContext` embeds is not cancelled by the task's SIGTERM (core ADR-0021
   decision 6).
7. **A task panic reaches the policy as an error.** The runtime recovers it and passes the panic
   value when it is an `error`, and otherwise an error with the value's text, as core ADR-0021
   decision 6 says.
8. **`airflow.FailTask(err)` fails the task without consulting the policy.** It wraps `err` in an
   `*airflow.FailTaskError`, which the runtime finds with `errors.As`, so it can be wrapped again
   on the way up.
9. **A TaskHandler takes no policy.** `airflow.TaskHandler(dagID, taskID, fn)` has no spec
   argument, so there is nowhere to set one. A stub TaskHandler gets no retry policy for now (core
   ADR-0021 decision 9).
10. **The runtime reports an error's type as core ADR-0021 decision 7 says.** `error_types` lists
    the type of each error that `errors.As` walks, in the same depth-first order and through every
    branch of a joined error, as its package path and type name, such as `*net/url.Error`.
11. **`airflow.RetryContext` is a `context.Context`, as `airflow.Context` is.** It embeds one and
    exposes the try number, `max_tries` and the task instance as methods, like `airflow.Context`
    and `airflow.CallbackContext`. The `context` package warns against storing a context in a
    struct, but ADR-0007 keeps that warning for domain types. `RetryContext` is built for one
    policy call and passed by value, so a policy can pass it straight to a client call.

## Signatures

```go
// package airflow
type DagSpec struct {
    RetryPolicy RetryPolicy // default for every task that sets none
    /* ... */
}
type TaskSpec struct {
    RetryPolicy RetryPolicy
    /* ... */
}

type RetryAction string

const (
    RetryActionDefault    RetryAction = "default"
    RetryActionRetry      RetryAction = "retry"
    RetryActionFail       RetryAction = "fail"
    RetryActionReschedule RetryAction = "reschedule"
)

type RetryDecision struct {
    Action            RetryAction
    Delay             *time.Duration // nil: the task's retry_delay
    Reason            string
    MaxReschedules    int            // 0: unset
    RescheduleTimeout time.Duration  // 0: unset
}

type RetryOption func(*RetryDecision)

func WithRetryDelay(d time.Duration) RetryOption
func WithRetryReason(reason string) RetryOption
func DecideRetry(opts ...RetryOption) RetryDecision
func DecideFail(reason string) RetryDecision
func DecideReschedule(maxReschedules int, timeout time.Duration, opts ...RetryOption) RetryDecision
func DecideDefault() RetryDecision

type RetryContext struct {
    context.Context
    // unexported fields
}

func (c RetryContext) TryNumber() int
func (c RetryContext) MaxTries() int
func (c RetryContext) TaskInstance() TaskInstance // ADR-0018's ti

type RetryPolicy interface{ /* sealed */ }
type RetryPolicyFunc func(ctx RetryContext, err error) RetryDecision
type RetryRule struct{ /* unexported */ }

func RetryOn[T error](d RetryDecision) RetryRule
func RetryOnIs(target error, d RetryDecision) RetryRule
func RetryOtherwise(d RetryDecision) RetryRule
func RetryRules(rules ...RetryRule) RetryPolicy
func RetryChain(policies ...RetryPolicy) RetryPolicy
func RetryNone() RetryPolicy // task only: opts out of the Dag's policy

type FailTaskError struct{ Err error }
func (e *FailTaskError) Error() string
func (e *FailTaskError) Unwrap() error
func FailTask(err error) error

// package python
func RetryPolicyRef(path string, kwargs map[string]any) airflow.RetryPolicy
```

## Example

```go
import (
    "context"
    "errors"
    "net/url"
    "os"
    "time"

    "github.com/apache/airflow/go-sdk/airflow"
    "github.com/apache/airflow/go-sdk/python"
)

const llmPolicy = "airflow.providers.common.ai.policies.retry.LLMRetryPolicy"

func newOrdersDag() *airflow.DagRef {
    dag := airflow.Dag("orders_sync", airflow.DagSpec{
        Queue: "golang",
        RetryPolicy: airflow.RetryChain(
            airflow.RetryRules(
                airflow.RetryOn[*AuthError](airflow.DecideFail("bad credentials")),
                airflow.RetryOnIs(context.DeadlineExceeded,
                    airflow.DecideRetry(airflow.WithRetryDelay(30*time.Second))),
                airflow.RetryOn[*url.Error](airflow.DecideRetry(airflow.WithRetryDelay(time.Minute))),
                airflow.RetryOn[*ClusterBusyError](airflow.DecideReschedule(
                    12, time.Hour, airflow.WithRetryDelay(5*time.Minute))),
            ),
            python.RetryPolicyRef(llmPolicy, map[string]any{"llm_conn_id": "pydanticai_default"}),
        ),
    })

    orders := dag.Task(fetchOrders, airflow.TaskSpec{
        TaskID:  "fetch_orders",
        Retries: 5,
        RetryPolicy: airflow.RetryPolicyFunc(func(ctx airflow.RetryContext, err error) airflow.RetryDecision {
            var rl *RateLimitError
            if !errors.As(err, &rl) {
                return airflow.DecideDefault()
            }
            if ctx.TryNumber() > 2 && quota.Exhausted(ctx) {
                return airflow.DecideFail("quota exhausted")
            }
            return airflow.DecideRetry(
                airflow.WithRetryDelay(rl.RetryAfter), airflow.WithRetryReason("rate limited"))
        }),
    })
    dag.Task(load, airflow.TaskSpec{
        Retries:     3,
        RetryPolicy: python.RetryPolicyRef("my_policies.orders_classifier", nil),
    }, airflow.Inputs(orders))
    dag.Task(publish, airflow.TaskSpec{
        RetryPolicy: airflow.RetryRules(
            airflow.RetryOn[*HTTPError](airflow.DecideRetry(airflow.WithRetryDelay(time.Minute))),
            airflow.RetryOtherwise(airflow.DecideFail("not retryable")),
        ),
    })
    dag.Task(audit, airflow.TaskSpec{Retries: 2, RetryPolicy: airflow.RetryNone()})
    return dag
}

func fetchOrders(actx airflow.Context) (Orders, error) {
    if os.Getenv("REGION") == "" {
        return Orders{}, airflow.FailTask(errors.New("REGION is not set"))
    }
    return api.Orders(actx)
}
```

`fetch_orders` uses its own function, `load` a Python factory and `publish` its own rules. `audit`
opts out of the Dag's chain and uses only its `Retries`. A task with no `RetryPolicy` would use the
Dag's chain.

## Consequences

- Sentinel errors work in an SDK policy through `airflow.RetryOnIs`. A Python reference sees only
  types and the message, so a policy that must recognize `context.DeadlineExceeded` is an SDK
  policy.
- `airflow.RetryOn[T]` needs an explicit type argument, which Go has supported since 1.18. A
  generic function cannot be aliased, so the `airflow` wrapper calls the internal one.
- The runtime waits on `EvaluateRetryPolicy` with no timeout of its own, since the supervisor always
  replies (core ADR-0021 decision 12).
