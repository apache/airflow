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

A data parameter of type `P` becomes a wiring-method parameter of type `Arg<? extends P>` in the
generated `@Airflow.Deps` view. `Arg<T>` is a sealed class that `TaskRef<T>` extends. `SwitchRef` is not an `Arg`, and it keeps no type for its cases:
`Case(task: TaskRef<*>)` takes a task of any return type.

## Decision

1. **`SwitchRef.output()` returns an `Arg<T>`** that stands for the chosen case's output. It goes
   wherever an `Arg<T>` can, which is a data parameter of a wiring method in an `@Airflow.Deps`
   class. The Dag writes it as the `case` binding of ADR-0032 decision 1.
2. **`SwitchRef` itself does not become an `Arg<T>`.** To fit a parameter of type
   `Arg<? extends Report>`, it would have to be a `SwitchRef<Report>`, and the annotation processor
   generates the wiring view's return type before the author calls `Case`. The processor cannot
   take the type from the cases: they are named by `Case` calls inside the wiring method's body,
   which an annotation processor does not see. A raw `SwitchRef` compiles, with unchecked warnings
   on every join and no check of the cases, and a `SwitchRef<?>` rejects every `Case` call. A method
   whose `T` javac infers from the parameter it fills needs no type from the processor.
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

## Alternatives considered

- **The author declares the switch's output type, and the switch itself is the input.**
  `@Airflow.Switch(id = "pick_cadence", output = Report.class)` would make the processor return a
  `SwitchRef<Report>` that extends `Arg<Report>`, with `Case(TaskRef<? extends T>)`. The author then
  writes `send(picked)` as in TypeScript and Go, and javac rejects a case whose return type does
  not fit, which `output()` cannot do. The costs:
  - the type is written twice, on the switch and on the consuming parameter;
  - a class literal cannot express a generic type such as `List<Report>`, so such a switch still
    needs another spelling;
  - without `output`, the processor returns `SwitchRef<Object>`, which only an `Object` parameter
    takes;
  - `SwitchRef` becomes generic, and `DagDef.Switch` in the interface style returns
    `SwitchRef<Object>`, because a `SwitchRef<?>` rejects every `Case` call.

  The Java SDK has no release yet, so the change breaks no user. This is the main open question of
  this ADR.
- **The switch's cases move to its annotation**, such as `cases = {"publish_daily",
  "publish_weekly"}`, so the processor reads their return types. It is rejected: the cases would
  leave the `@Airflow.Deps` class, which is meant to be the one place a Dag's dependencies are
  declared, they would become strings, and `javax.lang.model` offers no common supertype for cases
  that return different types.
