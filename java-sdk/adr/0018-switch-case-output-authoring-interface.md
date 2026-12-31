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

# ADR-0018: Switch Case Output Java Authoring Interface

## Status

Proposed.

## Context

A task after a switch often needs the output of whichever case ran. The `case` binding that
carries it, the checks the Dag processor runs on it, and how a runtime resolves it are in
[`airflow-core/adr/lang-sdk/0032`](../../airflow-core/adr/lang-sdk/0032-switch-case-output-across-lang-sdks.md).
In TypeScript and Go the author passes the switch itself as the task's input, as they pass any
upstream task. This ADR records the Java spelling, and why it is a method instead.

Today the documentation of `SwitchRef` tells the author to give the joining task a trigger rule
that tolerates a skipped upstream, such as `none_failed_min_one_success`. The task then reads the
switch's XCom and the chosen case's XCom through the `Client`.

A data parameter of a wiring method in an `@Airflow.Deps` class takes an `Arg<T>`, a sealed class
that `TaskRef<T>` extends. `SwitchRef` is not an `Arg`, and it keeps no type for its cases:
`Case(task: TaskRef<*>)` takes a task of any return type.

## Decision

1. **`SwitchRef.output()` returns an `Arg<T>`** that stands for the chosen case's output. It goes
   wherever an `Arg<T>` can, which is a data parameter of a wiring method in an `@Airflow.Deps`
   class. The Dag writes it as the `case` binding of ADR-0032 decision 1.
2. **`SwitchRef` itself does not become an `Arg<T>`.** To fit a parameter typed `Arg<Report>`, it
   would have to be a `SwitchRef<T>`. The wiring view returns the switch before any `Case` call, so
   javac has no `T` to infer there, and `Case` cannot narrow it, because Java generics have no union
   of the cases' types. An author would get a raw `SwitchRef` and an unchecked warning on every
   join, or the annotation processor would have to type each switch from its cases. A method
   whose `T` javac infers from the parameter it fills needs neither.
3. **`T` is not checked against the cases**, because `SwitchRef` carries no case types. This is the
   same as a `Class<? extends Task>` choice that is not a case: it compiles, and fails when the task
   runs.
4. **Passing it wires the join.** The task gets an edge from every case. When its config sets no
   `trigger_rule`, the task gets `none_failed_min_one_success`.
5. **Registration throws** when the task takes `output()` and sets a `trigger_rule` other than
   `none_failed_min_one_success` or `one_success`.
6. **The name is `output()`.** ADR-0032 defines a switch's value, as an input, to be the output of
   the case it chose, so `output()` names the same value that TypeScript and Go get by passing the
   switch. It is not `result()`, because `TaskRef.result()` already marks a Dag result task
   ([ADR-0010](0010-dag-result-authoring-interface.md)), which also makes `result()` on a switch
   throw.
7. **The runtime binds the `case` kind** with the two reads of ADR-0032 decision 4. The Java SDK
   resolves arguments from its own Dag (lang-sdk ADR-0007 G), so `TaskArgs` resolves a `case` input
   in the same way, and decodes the chosen case's output into the parameter type.

## Signature

```kotlin
// Switch.kt
class SwitchRef {
  /** The output of the case this switch chooses, for a task's data parameter. */
  fun <T> output(): Arg<T>
}
```

## Example

```java
@Airflow.Switch(id = "pick_cadence")
public Class<? extends Task> pickCadence(Client client) {
  return "weekly".equals(client.getVariable("cadence"))
      ? ReportsBuilder.PublishWeekly.class
      : ReportsBuilder.PublishDaily.class;
}

@Airflow.Task(id = "send")
public void send(Report report) { sendEmail(report); }

@Airflow.Deps
static class Wiring implements ReportsDeps {
  void depends() {
    var picked = pickCadence().Case(publishDaily()).Case(publishWeekly());
    send(picked.output());
  }
}
```

## Consequences

- The joining task no longer names the switch's task_id, and its trigger rule and edges come from
  the input.
- Java differs from TypeScript and Go: a task is passed by its reference, a switch through
  `output()`. Making `SwitchRef` an `Arg<T>` later stays possible, and `output()` would then remain
  as the explicit spelling.
- An interface-style Dag gets no new spelling. It passes no data arguments today, and reads the
  chosen case's XCom through the `Client` as before.
