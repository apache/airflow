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

# ADR-0007: TypeScript Authoring Interface for Retry Policies

## Status

Proposed.

## Context

What a retry policy is, where it runs, and how its decision becomes the task's state are in
[`airflow-core/adr/lang-sdk/0021`](../../airflow-core/adr/lang-sdk/0021-retry-policies-across-lang-sdks.md).
This ADR records the TypeScript spelling of them. The `python` module comes from core ADR-0019,
which this ADR extends.

## Decision

1. **`retryPolicy` is a `DagSpec` and `TaskSpec` field.** On `DagSpec` it applies to every task
   that sets none. It is hand-written, like `DagSpec.queue`, and the serializer sets
   `has_retry_policy` on each task that ends up with a policy.
2. **A policy is a function, a rule policy, a chain, or a `PythonRetryPolicyRef`.** The function
   takes the thrown value and a `RetryContext`, and may be async. It receives `unknown`, since
   JavaScript can throw any value.
3. **Decisions are built by `RetryDecision`.** `RetryDecision.retry`, `fail`, `reschedule` and
   `default` return plain objects tagged by `action`. Delays and the reschedule timeout are seconds,
   as elsewhere in the SDK. `reschedule` throws when it has neither `maxReschedules` nor
   `rescheduleTimeout`.
4. **`RetryPolicy.rules` and `RetryRule.on` build a rule policy.**
   `RetryRule.on(ErrorClass | ErrorClass[], decision)` matches with `instanceof`. With
   `{ matchSubclasses: false }` it matches only when the error's constructor is the class itself.
   `RetryRule.otherwise(decision)` matches any thrown value, so it goes last. A rule policy that
   matches nothing returns `default`.
5. **`RetryPolicy.chain` composes policies.** The first decision other than `default` wins, and a
   policy that throws counts as `default`, as core ADR-0021 decision 4 says. A chain can hold
   functions, rule policies, chains and Python references.
6. **`FailTaskError` fails the task without consulting the policy.** Any subclass does too.
7. **A TaskHandler takes no policy.** A stub TaskHandler gets no retry policy for now (core
   ADR-0021 decision 9). `TaskHandler`'s constructor has no options parameter, and it throws when an
   untyped caller passes a fourth argument.
8. **The runtime reports a thrown value's type as core ADR-0021 decision 7 says.** `error_types` is
   the prototype chain by `constructor.name`, ending at `Error`. A thrown value that is not an
   `Error` gets `[typeof value]`, such as `["string"]`.
9. **Everything is exported from `@apache-airflow/ts-sdk`.** The code lives in an internal `retry`
   module, and the package root re-exports it (core ADR-0021 decision 13). The builders hang off
   `RetryDecision`, `RetryRule` and `RetryPolicy`, so the root gets no generic names such as `on`
   or `chain`.

## Signatures

```ts
// @apache-airflow/ts-sdk
interface DagSpec {
  readonly retryPolicy?: RetryPolicy;   // default for every task that sets none
  /* ... */
}
interface TaskSpec {
  readonly retryPolicy?: RetryPolicy;
  /* ... */
}
class FailTaskError extends Error {}

type RetryDecision =
  | { readonly action: "default" }
  | { readonly action: "retry"; readonly delay?: number; readonly reason?: string }
  | { readonly action: "fail"; readonly reason?: string }
  | {
      readonly action: "reschedule";
      readonly delay?: number;
      readonly reason?: string;
      readonly maxReschedules?: number;
      readonly rescheduleTimeout?: number;
    };

const RetryDecision: {
  retry(options?: { delay?: number; reason?: string }): RetryDecision;
  fail(reason?: string): RetryDecision;
  reschedule(options: {
    delay?: number;
    reason?: string;
    maxReschedules?: number;
    rescheduleTimeout?: number;
  }): RetryDecision;
  default(): RetryDecision;
};

interface RetryContext {
  readonly tryNumber: number;
  readonly maxTries: number;
  readonly ti: TaskInstance;            // ADR-0018's ti
}

type RetryPolicyFn = (error: unknown, ctx: RetryContext) => RetryDecision | Promise<RetryDecision>;
type RetryPolicy = RetryPolicyFn | RulesPolicy | ChainPolicy | PythonRetryPolicyRef;
type ErrorClass = abstract new (...args: never[]) => Error;

const RetryRule: {
  on(
    error: ErrorClass | readonly ErrorClass[],
    decision: RetryDecision,
    options?: { matchSubclasses?: boolean },
  ): RetryRule;
  otherwise(decision: RetryDecision): RetryRule;
};
const RetryPolicy: {
  rules(...rules: RetryRule[]): RulesPolicy;
  chain(...policies: RetryPolicy[]): ChainPolicy;
};

// @apache-airflow/ts-sdk/python
function retryPolicyRef(path: string, kwargs?: JsonObject): PythonRetryPolicyRef;
```

## Example

```ts
import { Dag, FailTaskError, RetryDecision, RetryPolicy, RetryRule } from "@apache-airflow/ts-sdk";
import { python } from "@apache-airflow/ts-sdk/python";

const LLM = "airflow.providers.common.ai.policies.retry.LLMRetryPolicy";

export const dag = new Dag("orders_sync", {
  queue: "typescript",
  retryPolicy: RetryPolicy.chain(
    RetryPolicy.rules(
      RetryRule.on(AuthError, RetryDecision.fail("bad credentials")),
      RetryRule.on([TimeoutError, ConnectionResetError], RetryDecision.retry({ delay: 30 })),
      RetryRule.on(ClusterBusyError, RetryDecision.reschedule({ delay: 300, maxReschedules: 12 })),
    ),
    python.retryPolicyRef(LLM, { llm_conn_id: "pydanticai_default", include_traceback: true }),
  ),
});

const fetchOrders = dag.task(
  "fetch_orders",
  async () => {
    if (!process.env.REGION) throw new FailTaskError("REGION is not set");
    return api.orders();
  },
  {
    retries: 5,
    retryPolicy: (error) =>
      error instanceof RateLimitError
        ? RetryDecision.retry({ delay: error.retryAfter, reason: "rate limited" })
        : RetryDecision.default(),
  },
);

const load = dag.task("load", async (orders: Orders) => warehouse.write(orders), {
  retries: 3,
  // A policy that needs Python objects as arguments is built by a factory in the deployment.
  retryPolicy: python.retryPolicyRef("my_policies.orders_classifier"),
});

load(fetchOrders());
```

`fetch_orders` uses its own function. `load` uses the Python factory. A third task with no
`retryPolicy` would use the Dag's chain.

## Consequences

- `instanceof` fails across realms and for two copies of the same package. A rule that must match
  such errors can use a function policy that checks `error.name`.
- A Python reference sees an error's type as its `constructor.name`, which is not unique across
  packages, so a policy that must tell two classes apart is an SDK policy.
- The runtime waits on `EvaluateRetryPolicy` with no timeout of its own, since the supervisor always
  replies (core ADR-0021 decision 12). It overrides the 30-second default of other requests.
