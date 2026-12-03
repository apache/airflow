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

# 12. Retry policy authoring interface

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

1. **`RetryPolicy` is a `DagSpec` and `TaskSpec` field.** On `DagSpec` it applies to every task
   that sets none. The serializer sets `has_retry_policy` on each task that ends up with a policy.
2. **Policies live in a new `retry` package.** `retry.Policy` is a sealed interface. A
   `retry.Func`, `retry.Rules`, `retry.Chain` and `python.RetryPolicyRef` implement it.
3. **A decision is a `retry.Decision` value.** `retry.Retry`, `retry.Fail`, `retry.Reschedule` and
   `retry.Default` build one. Delays are `time.Duration`. `retry.Reschedule` panics when both
   bounds are zero, since a Dag that builds such a decision is a programming error.
4. **`retry.On[T]` and `retry.OnIs` build rules.** `On[T]` matches when `errors.As` finds a `T` on
   the error's chain. `OnIs` matches when `errors.Is(err, target)` is true. `retry.Otherwise`
   matches any error, so it goes last. `retry.Rules` tries rules in order, and returns
   `retry.Default()` when none matches.
5. **`retry.Chain` composes policies.** The first decision other than `default` wins. A policy that
   panics counts as `default`, which the runtime recovers and logs, as core ADR-0021 decision 4
   says for a policy that throws.
6. **`airflow.FailTask(err)` fails the task without consulting the policy.** It wraps `err` in an
   `*airflow.FailTaskError`, which the runtime finds with `errors.As`, so it can be wrapped again
   on the way up.
7. **A TaskHandler takes no policy.** `airflow.TaskHandler(dagID, taskID, fn)` has no spec
   argument, so there is nowhere to set one. A stub TaskHandler gets no retry policy for now (core
   ADR-0021 decision 9).
8. **The runtime reports an error's type as core ADR-0021 decision 7 says.** `error_types` lists
   the type of each error on the `errors.Unwrap` chain as its package path and type name, such as
   `*net/url.Error`. A joined error contributes the types of its first branch only.

## Signatures

```go
// package airflow
type DagSpec struct {
    RetryPolicy retry.Policy // default for every task that sets none
    /* ... */
}
type TaskSpec struct {
    RetryPolicy retry.Policy
    /* ... */
}
type FailTaskError struct{ Err error }
func (e *FailTaskError) Error() string
func (e *FailTaskError) Unwrap() error
func FailTask(err error) error

// package retry
type Action string

const (
    ActionDefault    Action = "default"
    ActionRetry      Action = "retry"
    ActionFail       Action = "fail"
    ActionReschedule Action = "reschedule"
)

type Decision struct {
    Action            Action
    Delay             *time.Duration // nil: the task's retry_delay
    Reason            string
    MaxReschedules    int            // 0: unset
    RescheduleTimeout time.Duration  // 0: unset
}

type Option func(*Decision)

func WithDelay(d time.Duration) Option
func WithReason(reason string) Option
func Retry(opts ...Option) Decision
func Fail(reason string) Decision
func Reschedule(maxReschedules int, timeout time.Duration, opts ...Option) Decision
func Default() Decision

type Context struct {
    context.Context
    TryNumber int
    MaxTries  int
    TI        airflow.TaskInstance // ADR-0018's ti
}

type Policy interface{ isPolicy() }
type Func func(ctx Context, err error) Decision
type Rule struct{ /* unexported */ }

func On[T error](d Decision) Rule
func OnIs(target error, d Decision) Rule
func Otherwise(d Decision) Rule
func Rules(rules ...Rule) Policy
func Chain(policies ...Policy) Policy

// package python
func RetryPolicyRef(path string, kwargs map[string]any) retry.Policy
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
    "github.com/apache/airflow/go-sdk/retry"
)

const llmPolicy = "airflow.providers.common.ai.policies.retry.LLMRetryPolicy"

func newOrdersDag() *airflow.DagRef {
    dag := airflow.Dag("orders_sync", airflow.DagSpec{
        Queue: "golang",
        RetryPolicy: retry.Chain(
            retry.Rules(
                retry.On[*AuthError](retry.Fail("bad credentials")),
                retry.OnIs(context.DeadlineExceeded, retry.Retry(retry.WithDelay(30*time.Second))),
                retry.On[*url.Error](retry.Retry(retry.WithDelay(time.Minute))),
                retry.On[*ClusterBusyError](retry.Reschedule(12, 0, retry.WithDelay(5*time.Minute))),
            ),
            python.RetryPolicyRef(llmPolicy, map[string]any{"llm_conn_id": "pydanticai_default"}),
        ),
    })

    orders := dag.Task(fetchOrders, airflow.TaskSpec{
        Retries: 5,
        RetryPolicy: retry.Func(func(ctx retry.Context, err error) retry.Decision {
            var rl *RateLimitError
            if errors.As(err, &rl) {
                return retry.Retry(retry.WithDelay(rl.RetryAfter), retry.WithReason("rate limited"))
            }
            return retry.Default()
        }),
    })
    dag.Task(load, airflow.TaskSpec{
        Retries:     3,
        RetryPolicy: python.RetryPolicyRef("my_policies.orders_classifier", nil),
    }, airflow.Inputs(orders))
    return dag
}

func fetchOrders(ctx context.Context) (Orders, error) {
    if os.Getenv("REGION") == "" {
        return Orders{}, airflow.FailTask(errors.New("REGION is not set"))
    }
    return api.Orders(ctx)
}
```

`fetch_orders` uses its own function and `load` uses a Python factory. A task with no
`RetryPolicy` would use the Dag's chain.

## Consequences

- Sentinel errors work in an SDK policy through `retry.OnIs`. A Python reference sees only types
  and the message, so a policy that must recognize `context.DeadlineExceeded` is an SDK policy.
- `retry.On[T]` needs an explicit type argument, which Go has supported since 1.18.
- The runtime stops copying the error message into `retry_reason` (core ADR-0021 decision 11).
- The runtime waits on `EvaluateRetryPolicy` with no timeout of its own, since the supervisor always
  replies (core ADR-0021 decision 13).
