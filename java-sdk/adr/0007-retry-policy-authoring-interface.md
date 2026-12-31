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

# ADR-0007: Java Authoring Interface for Retry Policies

## Status

Proposed.

## Context

The shared contract for retry policies is in
[`airflow-core/adr/lang-sdk/0021`](../../airflow-core/adr/lang-sdk/0021-retry-policies-across-lang-sdks.md).
This ADR records the Java spelling of it on the interface surface (`DagDef`) and on the generated
`@Airflow` annotation surface. The `Python` class of Python references comes from core ADR-0019.

## Decision

1. **`retryPolicy` is a method on `DagDef` and on every task handle.** The task handles are
   `TaskRef`, `TaskDef` for `addTask`, `ConditionRef` for `If` and `SwitchRef` for `Switch`. On
   `DagDef` it applies to every task that sets no policy. A second call replaces the first. The
   serializer sets `has_retry_policy` on each task that ends up with a policy. The generated
   `@Airflow.Task` has no `hasRetryPolicy` attribute. `RetryPolicies.none()` on a task handle, or
   from a task's `@Airflow.RetryPolicy` factory, opts the task out of the Dag's policy (core
   ADR-0021 decision 3). `DagDef.retryPolicy`, `RetryPolicies.chain` and a Dag-level factory throw
   `IllegalArgumentException` on it. `retryPolicy(null)` throws `NullPointerException`, like every
   SDK method whose Kotlin parameter is not nullable.
2. **`RetryPolicy` is a functional interface.** It takes the `Throwable` and a `RetryContext`, so a
   lambda or method reference is a policy. `RetryPolicies.rules`, `RetryPolicies.chain` and
   `Python.retryPolicyRef` return implementations of it, so a chain mixes them freely.
   `RetryPolicies.chain` throws `IllegalArgumentException` when it gets no policies.
3. **`RetryDecision` is immutable.** `retry()`, `fail(reason)`, `reschedule(maxReschedules,
   timeout)` and `useDefault()` start one, since `default` is a Java keyword. `delay` and `reason`
   return a copy. In `reschedule`, a `maxReschedules` of `0` and a `null` `timeout` both mean
   unset. Python rejects a zero count, so `0` is free to mean unset. It throws
   `IllegalArgumentException` when both are unset, when `maxReschedules` is negative, or when
   `timeout` is zero or negative, as Python does.
   `delay` throws on a negative duration and on a `fail` or `useDefault` decision, and `reason`
   throws on a `useDefault` decision, since Python's builders give neither. The runtime builds a
   `default` with a reason from a Python reference's reply through a module-internal factory
   (Kotlin `internal`), and reads a decision's delay, reason and bounds through module-internal
   accessors (core ADR-0021 decision 2).
4. **`RetryRule.on(Class...)` builds rules.** It matches with `instanceof`, or the exact class
   after `exactType()`. `then(decision)` completes the rule. `RetryRule.otherwise()` matches any
   `Throwable`, so it goes last. A rule policy that matches nothing returns `useDefault()`. A rule
   looks at the thrown throwable itself, not at its cause chain.
5. **`AirflowFailException` fails the task without consulting the policy.** It is public, and any
   subclass does the same. As in Python, the task has to throw it itself: one that is only the
   cause of what the task throws does not count.
   A task that ran past its `execution_timeout`, or whose timeout had already elapsed when it was due
   to start, gives its policy a `TaskTimeoutException`, as Python's policy gets `AirflowTaskTimeout`.
   The runtime compares the time the task failed with its own deadline, so the arrival time of a
   stop signal does not decide it. It stops only a `TriggerDagRun` task that waits for its run, at
   the deadline. Any other task runs until the supervisor's `SIGTERM`.
6. **The annotation surface has `@Airflow.RetryPolicy`.** On a method of the Dag class, it is the
   Dag's policy without `task`. With `task`, it is that task's policy, and goes in the class that
   declares the task and names it without its group's prefix, as `@Airflow.OnKill` does. The
   method's return type picks its form:
   - `RetryDecision m(Throwable error, RetryContext context)` is the policy. It runs on each
     failure.
   - `RetryPolicy m()` is a factory. The SDK calls it once when it builds the Dag, as it calls a
     method returning `TriggerDagRun`, and uses what it returns. This form can return rules, chains
     and Python references, which [ADR-0005][adr-0005] could not put on an annotation since an
     annotation attribute cannot hold a `Map` of kwargs.

   The build fails when two methods set a policy for the same task or for the Dag, when `task`
   names no task of its class, when the method has another signature or is private, static or
   abstract, and when a factory throws a checked exception, since it runs where the Dag is built.
7. **A TaskHandler takes no policy.** A stub TaskHandler gets no retry policy (core ADR-0021
   decision 9). The build fails when `@Airflow.RetryPolicy` is on a class that is neither
   an `@Airflow.Dag` class nor an `@Airflow.TaskGroup` or `@Airflow.Loop` class of one, such as a
   class that has only `@Airflow.TaskHandler` methods.
8. **The runtime reports a throwable's type as core ADR-0021 decision 7 says.** `error_types` is the
   superclass chain by name, from the thrown class to `java.lang.Throwable`. The names are what
   `Class.getName` returns, so a nested class reads `Outer$Inner`.
   Interfaces are left out. The generated task class calls an annotated method directly, so
   policies, rules and `error_types` see what the method threw.
9. **The public types are in `org.apache.airflow.sdk`.** Java cannot re-export, so `RetryPolicy`,
   `RetryDecision`, `RetryRule`, `RetryPolicies`, `RetryContext`, `RetryAction`,
   `AirflowFailException` and `TaskTimeoutException` are declared in the SDK's main package, beside
   `DagDef` and `Task`, and the runtime's evaluation of them is internal to the SDK (core ADR-0021
   decision 13). A Dag class that imports `org.apache.airflow.sdk.*` gets them all.

## Signatures

```java
// org.apache.airflow.sdk
enum RetryAction { DEFAULT, RETRY, FAIL, RESCHEDULE }

final class RetryDecision {
  static RetryDecision retry();
  static RetryDecision fail(String reason);
  static RetryDecision fail();
  static RetryDecision reschedule(int maxReschedules, Duration timeout);   // maxReschedules 0 or timeout null: unset
  static RetryDecision useDefault();
  RetryDecision delay(Duration delay);
  RetryDecision reason(String reason);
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
  static RetryPolicy none();                     // task only: opts out of the Dag's policy
}

// org.apache.airflow.sdk.python.Python
static PythonRetryPolicyRef retryPolicyRef(String path);
static PythonRetryPolicyRef retryPolicyRef(String path, Map<String, Object> kwargs);   // implements RetryPolicy

// org.apache.airflow.sdk
DagDef retryPolicy(RetryPolicy policy);
TaskRef<T> retryPolicy(RetryPolicy policy);
TaskDef retryPolicy(RetryPolicy policy);
ConditionRef retryPolicy(RetryPolicy policy);
SwitchRef retryPolicy(RetryPolicy policy);
class AirflowFailException extends RuntimeException {
  AirflowFailException(String message);
  AirflowFailException(String message, Throwable cause);
}
class TaskTimeoutException extends RuntimeException {   // what a policy gets for a timeout
  TaskTimeoutException(String message, Throwable cause);   // cause: what the task threw, or null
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
                    .then(RetryDecision.reschedule(0, Duration.ofHours(1))
                        .delay(Duration.ofMinutes(5)))),
            Python.retryPolicyRef(LLM, Map.of("llm_conn_id", "pydanticai_default"))));

    dag.task("fetch_orders", FetchOrders.class).config("retries", 5)
        .retryPolicy((error, context) -> {
          if (!(error instanceof RateLimitException)) return RetryDecision.useDefault();
          if (context.tryNumber > 2 && quota.exhausted()) {
            return RetryDecision.fail("quota exhausted");
          }
          var limited = (RateLimitException) error;
          return RetryDecision.retry().delay(limited.retryAfter()).reason("rate limited");
        });
    dag.task("load", Load.class).config("retries", 3)
        .retryPolicy(Python.retryPolicyRef("my_policies.orders_classifier"));
    dag.task("publish", Publish.class)
        .retryPolicy(RetryPolicies.rules(
            RetryRule.on(HttpException.class).exactType()
                .then(RetryDecision.retry().delay(Duration.ofMinutes(1))),
            RetryRule.otherwise().then(RetryDecision.fail("not retryable"))));
    dag.task("audit", Audit.class).config("retries", 2).retryPolicy(RetryPolicies.none());
    return dag;
  }

  public static class FetchOrders implements Task {
    @Override
    public void execute(Context context, Client client) {
      String region = System.getenv("REGION");
      if (region == null) throw new AirflowFailException("REGION is not set");
      try {
        client.setXCom(api.orders(region));
      } catch (UnknownRegionException e) {
        throw new AirflowFailException("REGION is not served: " + region, e);
      }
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
    return error instanceof RateLimitException
        ? RetryDecision.retry().delay(((RateLimitException) error).retryAfter()).reason("rate limited")
        : RetryDecision.useDefault();
  }

  @Airflow.Deps
  static class Wiring implements OrdersSyncAnnotatedDeps {
    void depends() {
      load(fetchOrders());
    }
  }
}
```

In both, `fetch_orders` uses its own policy. In the interface example `load` uses a Python factory,
`publish` its own rules, and `audit` opts out of the Dag's chain and uses only its `retries`. In the
annotation example `load` uses the Dag's chain.

## Rejected alternatives

**Set the policy with `config("retry_policy", policy)`.** `config` takes only settings of the
serialization schema and checks each value against its schema type. A policy is code that is never
serialized, so it would need a special key typed as `Object`, which loses the compile-time check of
the policy. A method keeps it typed, as [ADR-0005][adr-0005]'s callback methods do.

## Consequences

- The annotation `@Airflow.RetryPolicy` and the interface `RetryPolicy` share a simple name. The
  annotation is always written through `Airflow`, so a Dag class can use both. A class that
  imports `org.apache.airflow.sdk.Airflow.*` has to qualify one of them.
- The factory form also gives the annotation surface Python references for retry policies.
  [ADR-0005][adr-0005] can take the same approach for callbacks later.
- The runtime waits on `EvaluateRetryPolicy` with no timeout of its own, since the supervisor always
  replies (core ADR-0021 decision 12).

[adr-0005]: https://github.com/apache/airflow/pull/77771
