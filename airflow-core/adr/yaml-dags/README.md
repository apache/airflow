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

# Architectural Decision Records — YAML Dags

These ADRs record decisions about the YAML Dag format: its syntax, how the importer builds a Dag
from a document, and how a document references code. The format's user documentation is
[Writing Dags in YAML](../../docs/authoring-and-scheduling/yaml-dags.rst). Decisions that apply to
every Language SDK, including how YAML `run:` tasks reach a task handler, are in
[`lang-sdk/`](../lang-sdk).

- [ADR-0001](0001-task-mapping-authoring-interface.md): task mapping — the YAML authoring interface for `$expand`, `$zip`, and `$concat`.
- [ADR-0002](0002-python-values-and-callables.md): Python values and callables — the `$import` marker for callbacks and operator arguments.
- [ADR-0003](0003-references-in-other-languages.md) (draft): references in other languages — the direction ADR-0002 leaves room for.
- [ADR-0004](0004-templated-objects.md): templated objects — how a `$t` renders in a notifier constructed with `$import`.
- [ADR-0005](0005-task-groups.md): task groups — `group:` items in `tasks:`, relative references, group templates, and group arguments read with `$arg`.
- [ADR-0006](0006-mapped-task-groups.md): mapped task groups — ADR-0001's markers in a group's `with:`, and room for mapping inside a mapped group.
- [ADR-0007](0007-environment-variables.md): environment variables — the `$envsub` marker, which substitutes environment variables into a string when the Dag is built.
- [ADR-0008](0008-assets.md): assets and asset schedules — the `assets:` list, the `$asset` marker, and asset conditions in `schedule:`.
- [ADR-0009](0009-nested-import-paths.md): nested import paths — the `module:attr` form of an import path, for `$import` and `uses:`.
- [ADR-0010](0010-python-values-in-more-places.md): Python values in more places — `$import` on the remaining Dag- and task-level keys, in a timetable's arguments, and in `run:`.
- [ADR-0011](0011-file-paths.md): file paths — `$f` paths anywhere in the Dag bundle, and the `relative_to` option.
