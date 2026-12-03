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

# ADR-0006: Java Authoring Interface for Retry Policies

## Status

Proposed.

## Context

The shared contract for retry policies is in
[`airflow-core/adr/lang-sdk/0021`](../../airflow-core/adr/lang-sdk/0021-retry-policies-across-lang-sdks.md).
This ADR records the Java spelling of it on the interface surface (`DagDef`) and on the generated
`@Airflow` annotation surface. The `Python` class of Python references comes from core ADR-0019.

## Decision

1. **`retryPolicy` is a method on `DagDef` and `TaskRef`.** On `DagDef` it applies to every task
   that sets none. A second call replaces the first. The serializer sets `has_retry_policy` on each
   task that ends up with a policy.
2. **`RetryPolicy` is a functional interface.** It takes the `Throwable` and a `RetryContext`, so a
   lambda or method reference is a policy. `RetryPolicies.rules`, `RetryPolicies.chain` and
   `Python.retryPolicyRef` return implementations of it, so a chain mixes them freely.
3. **`RetryDecision` is immutable.** `retry()`, `fail(reason)`, `reschedule()` and `useDefault()`
   start one, since `default` is a Java keyword. `delay`, `reason`, `maxReschedules` and
   `rescheduleTimeout` return a copy. A `reschedule()` decision with no bound throws when the
   runtime applies it, and the runtime then uses `default` (core ADR-0021 decision 10).
4. **`RetryRule.on(Class...)` builds rules.** It matches with `instanceof`, or the exact class
   after `exactType()`. `then(decision)` completes the rule. `RetryRule.otherwise()` matches any
   `Throwable`, so it goes last. A rule policy that matches nothing returns `useDefault()`.
5. **`AirflowFailException` fails the task without consulting the policy.** It is public, and any
   subclass does the same.
6. **The annotation surface has `@Airflow.RetryPolicy`.** On a method of the Dag class, it is the
   Dag's policy without `task` and a task's policy with it. The method's return type picks its form:
   - `RetryDecision m(Throwable error, RetryContext context)` is the policy. It runs on each
     failure.
   - `RetryPolicy m()` is a factory. The SDK calls it once when it
     builds the Dag, as it calls a method returning `TriggerDagRun`, and uses what it returns. This
     form can return rules, chains and Python references, which ADR-0005 could not put on an
     annotation since an annotation attribute cannot hold a `Map` of kwargs.

   The build fails when two methods set a policy for the same task or for the Dag, when `task`
   names no task of the Dag, and when the method has another signature.
7. **A TaskHandler takes no policy.** A stub TaskHandler gets no retry policy for now (core
   ADR-0021 decision 9). The build fails when `@Airflow.RetryPolicy` is on a class without
   `@Airflow.Dag`, such as one that has only `@Airflow.TaskHandler` methods.
8. **The runtime reports a throwable's type as core ADR-0021 decision 7 says.** `error_types` is the
   superclass chain by fully qualified name, from the thrown class to `java.lang.Throwable`.
   Interfaces are left out.
9. **The public types are in `org.apache.airflow.sdk`.** Java cannot re-export, so `RetryPolicy`,
   `RetryDecision`, `RetryRule`, `RetryPolicies`, `RetryContext`, `RetryAction` and
   `AirflowFailException` are declared in the SDK's main package, beside `DagDef` and `Task`, and
   delegate to an internal `retry` package (core ADR-0021 decision 13). A Dag class that imports
   `org.apache.airflow.sdk.*` gets them all.

## Signatures

```java
// org.apache.airflow.sdk
enum RetryAction { DEFAULT, RETRY, FAIL, RESCHEDULE }

final class RetryDecision {
  static RetryDecision retry();
  static RetryDecision fail(String reason);
  static RetryDecision reschedule();
  static RetryDecision useDefault();
  RetryDecision delay(Duration delay);
  RetryDecision reason(String reason);
  RetryDecision maxReschedules(int maxReschedules);
  RetryDecision rescheduleTimeout(Duration timeout);
  RetryAction action();
}

@FunctionalInterface
interface RetryPolicy {
  RetryDecision evaluate(Throwable error, RetryContext context) throws Exception;
}

final class RetryContext {
  public final int tryNumber;
  public final int maxTries;
  public final TaskInstance ti;          // ADR-0018's ti
}

final class RetryRule {
  @SafeVarargs static RetryRule on(Class<? extends Throwable>... types);
  static RetryRule otherwise();
  RetryRule exactType();
  RetryRule then(RetryDecision decision);
}

final class RetryPolicies {
  static RetryPolicy rules(RetryRule... rules);
  static RetryPolicy chain(RetryPolicy... policies);
}

// org.apache.airflow.sdk.python.Python
static PythonRetryPolicy retryPolicyRef(String path);
static PythonRetryPolicy retryPolicyRef(String path, Map<String, Object> kwargs);   // implements RetryPolicy

// org.apache.airflow.sdk
DagDef retryPolicy(RetryPolicy policy);
TaskRef<T> retryPolicy(RetryPolicy policy);
class AirflowFailException extends RuntimeException {
  AirflowFailException(String message);
  AirflowFailException(String message, Throwable cause);
}

// org.apache.airflow.sdk.Airflow (annotation surface)
@interface RetryPolicy { String task() default ""; }   // "" means the Dag's policy
```

## Example

The interface surface:

```java
import java.time.Duration;
import java.util.Map;
import org.apache.airflow.sdk.*;
import org.apache.airflow.sdk.python.Python;

public class OrdersSync {
  static final String LLM = "airflow.providers.common.ai.policies.retry.LLMRetryPolicy";

  public static DagDef dag() {
    var dag = new DagDef("orders_sync").config("queue", "java")
        .retryPolicy(RetryPolicies.chain(
            RetryPolicies.rules(
                RetryRule.on(AuthException.class).then(RetryDecision.fail("bad credentials")),
                RetryRule.on(SocketTimeoutException.class, ConnectException.class)
                    .then(RetryDecision.retry().delay(Duration.ofSeconds(30))),
                RetryRule.on(ClusterBusyException.class)
                    .then(RetryDecision.reschedule().delay(Duration.ofMinutes(5)).maxReschedules(12))),
            Python.retryPolicyRef(LLM, Map.of("llm_conn_id", "pydanticai_default"))));

    dag.task("fetch_orders", FetchOrders.class).config("retries", 5)
        .retryPolicy((error, context) -> error instanceof RateLimitException e
            ? RetryDecision.retry().delay(e.retryAfter()).reason("rate limited")
            : RetryDecision.useDefault());
    dag.task("load", Load.class).config("retries", 3)
        .retryPolicy(Python.retryPolicyRef("my_policies.orders_classifier"));
    return dag;
  }

  public static class FetchOrders implements Task {
    @Override
    public void execute(Context context, Client client) {
      if (System.getenv("REGION") == null) throw new AirflowFailException("REGION is not set");
      client.setXCom(api.orders());
    }
  }
}
```

The annotation surface:

```java
@Airflow.Dag(id = "orders_sync_annotated", queue = "java")
public class OrdersSyncAnnotated {
  static final String LLM = "airflow.providers.common.ai.policies.retry.LLMRetryPolicy";

  @Airflow.Task(id = "fetch_orders", retries = 5)
  public Orders fetchOrders(Client client) {
    if (System.getenv("REGION") == null) throw new AirflowFailException("REGION is not set");
    return api.orders();
  }

  @Airflow.Task(id = "load", retries = 3)
  public void load(Orders orders) { /* ... */ }

  @Airflow.RetryPolicy
  public RetryPolicy dagPolicy() {
    return RetryPolicies.chain(
        RetryPolicies.rules(RetryRule.on(AuthException.class).then(RetryDecision.fail("bad credentials"))),
        Python.retryPolicyRef(LLM, Map.of("llm_conn_id", "pydanticai_default")));
  }

  @Airflow.RetryPolicy(task = "fetch_orders")
  public RetryDecision fetchOrdersPolicy(Throwable error, RetryContext context) {
    return error instanceof RateLimitException e
        ? RetryDecision.retry().delay(e.retryAfter()).reason("rate limited")
        : RetryDecision.useDefault();
  }
}
```

In both, `fetch_orders` uses its own policy. In the interface example `load` uses a Python factory,
and in the annotation example it uses the Dag's chain.

## Consequences

- The annotation `@Airflow.RetryPolicy` and the interface `RetryPolicy` share a simple name. The
  annotation is always written through `Airflow`, so a Dag class can use both. A class that
  imports `org.apache.airflow.sdk.Airflow.*` has to qualify one of them.
- The factory form also gives the annotation surface Python references for retry policies. ADR-0005
  can take the same approach for callbacks later.
- The runtime waits on `EvaluateRetryPolicy` with no timeout of its own, since the supervisor always
  replies (core ADR-0021 decision 12).
