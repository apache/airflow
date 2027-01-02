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

# ADR-0003: References in Other Languages

## Status

Draft.

## Context

[ADR-0002](0002-python-values-and-callables.md) adds `$import`, which references a Python object. Not every reference has to be Python, and which language applies depends on what is referenced:

- **Plugins that Airflow runs itself**, such as a timetable the scheduler runs, are Python objects whatever language the Dag is written in.
- **Dag-level callbacks** run, in most SDKs, in the language the Dag is defined in. That is Python for a YAML Dag today. Running them in any language should be possible later, with the runtime selected through a queue, as a task's is, rather than by naming a language.
- **Task-level callbacks** run, in most SDKs, in the same language as the task's definition. For a stub task, that means the stub's language, not the handler's. Running them in the handler's language should also be possible later.

A queue already selects a language. A `run:` task's queue is mapped to a coordinator through `[sdk] queue_to_coordinator` ([AIP-108](https://cwiki.apache.org/confluence/x/pY4mGQ)), so the task's language is not written in the document at all. With callbacks routed through executors ([#76303](https://github.com/apache/airflow/pull/76303), a prerequisite of [AIP-130](https://cwiki.apache.org/confluence/spaces/AIRFLOW/pages/462817473/WIP+AIP-130+Run+Dag+parsing+through+executors)), a Dag's callbacks, and the callbacks of tasks that never started, run on the default queue of the Dag's team. A started task's callbacks use the task's own queue.

## Direction

1. **A document never names a language.** Which language resolves a reference follows from the queue that reference runs on, as it does for a `run:` task.

2. **Plugins that Airflow runs itself stay Python.** A timetable is always referenced as a Python object, and takes no option that selects a runtime.

3. **A Dag-level callback with `$import` is resolved by the language of the team's default queue.** For a YAML Dag this is Python, as ADR-0002 specifies.
   - This applies when callbacks are routed through executors (`[callbacks] route_dag_processor_callbacks`). Otherwise they run in the Dag processor, which is Python as well.
   - A callback in another language is a separate form on the same keys: a callback stub that selects its queue, as a task does. It is a mapping without a `$` key, so it cannot be mistaken for `$import`. Dag-level `$import` does not take a runtime option.

4. **A task-level callback with `$import` takes an optional `runtime` option.**
   - `runtime: dag`, the default, is the language the team's default queue routes to. This is what ADR-0002's `$import` means, a Python callback, so documents written for ADR-0002 keep their meaning.
   - `runtime: task` is the language the task's own queue routes to: the handler's for a `run:` task, and the operator's for a `uses:` task once an operator can be written in another language.
   - The option is the same on both task kinds, and optional on both. Running a callback with the task's definition is what every SDK does, so `dag` is a lasting default, not a placeholder.
   - `runtime` selects the language that resolves the reference, not where the callback runs. Where a callback runs follows Airflow's rules: in the task's process, or for a routed callback, on the queue #76303 picks.

5. **An `$import` value under `with:` is resolved by the operator's runtime.** There is no choice to make, because the value is passed to the operator, so no option is needed. Every operator is Python today.

## Open Questions

- **A separate marker for references in other languages**, such as `{$lang_sdk_import: go_pkg.alerts.Notify, queue: go}`, instead of a `runtime` option on `$import`. The Language SDKs treat Python as the special case (`python.callbackRef`), and the YAML format would mirror it by making the non-Python reference special. Alternatively, the importer could choose how to resolve `$import` from the queue alone, with the coordinators reporting what they can resolve, so the document needs neither a second marker nor a `runtime` option.
- **The operand of `runtime: task`.** It could be a name in the handler's language, such as a Java class and method. It could also be a callback the handler registers, as task handlers are registered rather than named in YAML, so the document only selects the side.
- **When a called `$import` is evaluated on the task side.** Probably when that runtime uses the value, not when the Dag is built, which ADR-0002 Decision 6 specifies for Python.
- **The shape of the Dag-level callback stub**, and how it selects a queue.
- **Whether `$map`'s `apply:`** ([ADR-0001](0001-task-mapping-authoring-interface.md) Decision 4) follows the same `runtime` rule.
- **A default queue that routes to a non-Python runtime.** A Python `$import` on a Dag-level callback would then fail when the callback runs. Whether the importer should detect this earlier is open.
- **The option's name.** `runtime` is the working name; `side`, `in`, and `resolve` are alternatives.

## Rejected Alternatives

- **A `lang:` option**, such as `lang: python`. For YAML, Python describes how the importer happens to be implemented, not what the author chose. It also cannot say "the handler's language": a `run:` task's language comes from its queue and the deployment's coordinator mapping, so a language written in the document could contradict that mapping.
- **Requiring `runtime` on every task-level callback.** `dag` is a lasting default, so requiring it adds a key to every callback without changing anything.
- **A `queue:` option with the keywords `dag` and `task`.** A real queue could be named `task`. An option that takes a queue name fits the Dag-level callback stub better.
