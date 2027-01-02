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

# ADR-0008: Assets and Asset Schedules

## Status

Proposed.

## Context

A YAML Dag cannot be scheduled on an asset. `schedule:` takes a cron expression or preset, null, or a timetable as `{uses, with}`, and no marker in a timetable's `with:` gives an asset, so one cannot be given to it either. A task's `inlets` and `outlets` take only `$import` ([ADR-0002](0002-python-values-and-callables.md), Decision 7), so an asset, or an asset alias, must be defined in Python first. ADR-0002 leaves a language-neutral spelling of an asset to a later decision, which is this one.

This ADR adds a top-level `assets:` list that declares assets and asset aliases, a `$asset` marker that refers to either, and an asset form of `schedule:`:

```yaml
$schema: https://airflow.apache.org/schemas/dag/2027-02-28.json
dag_id: daily_report
assets:
  - name: orders                  # a mapping takes name, uri, or both
    uri: s3://bucket/orders
    group: sales
  - name: customers               # with only one, the other has the same value
  - s3://bucket/reports           # a string is both the name and the URI
  - alias: daily-exports
schedule: {$asset: {name: orders}}
tasks:
  - id: report
    uses: my_pkg.operators.ReportOperator
    inlets: [{$asset: {name: customers}}]
    outlets:
      - {$asset: {uri: s3://bucket/reports}}
      - {$asset: {alias: daily-exports}}
```

The concepts are the ones the Language SDKs share, proposed in [Language SDK ADR-0019](../lang-sdk/0019-assets-and-timetables-across-lang-sdks.md) on assets and timetables: assets, references by name or URI, asset aliases, watchers, `all` and `any` conditions, and a task's inlets and outlets.

## Decision

1. **The Dag's `assets:` lists the assets and asset aliases the document declares.** Each item takes one of these forms:

   | Item | Declares |
   |---|---|
   | a string, or an `$envsub` giving one | an asset with that string as both its name and its URI |
   | a mapping with `name`, `uri`, or both | an asset; a missing one of the two takes the other's value |
   | a mapping with `alias` | an asset alias |
   | a called `$import` | the asset or alias the call returns, such as one of a custom class |
   | an uncalled `$import` | the asset or alias the import path names |

   - An asset mapping takes the arguments of the Python `Asset` class, under the same names and with the same meaning and defaults, including arguments added to `Asset` later. An argument that takes an object is written as a mapping of that object's arguments.
   - An alias mapping takes `alias`, the alias's name, and the other arguments of `AssetAlias` in the same way.
   - Any other key is an error. So is an `$import` that gives anything but an asset or an asset alias.
   - A mapping's values allow `$envsub`, `$const`, and `$import`. Any other marker is an error.
   - `$asset` is an error anywhere in `assets:`, including the arguments of a call.
   - Two declared assets with the same name or the same URI are an error, since `$asset` could not tell them apart. So are two declared aliases with the same name. An alias may share its name with an asset. Conflicts with assets declared elsewhere are left to Airflow.
   - A declared asset or alias that nothing in the Dag refers to has no effect. Airflow registers only what a schedule, inlet, or outlet uses, so another document cannot refer to it.

2. **`$asset` refers to an asset or alias.** Its operand is a mapping with exactly one of `name`, `uri`, or `alias`, whose value is a string, or an `$envsub` or `$const` giving one. The marker has no options.

   ```yaml
   {$asset: {name: orders}}
   {$asset: {uri: s3://bucket/orders}}
   {$asset: {alias: daily-exports}}
   ```

   - If `assets:` declares a match, `$asset` gives that declared object. A name matches an asset's name, a URI matches its URI after the normalization Airflow applies to asset URIs, and an alias matches an alias's name.
   - Otherwise, `name` and `uri` give a reference to an asset defined elsewhere, which Airflow resolves later, and `alias` gives an alias of that name with the default group. No declaration is needed.

3. **An asset is used with `$asset` in these places:**

   | Place | What it takes |
   |---|---|
   | `schedule` | a condition (Decision 5) |
   | a task's `inlets` and `outlets` | `$asset`, `$import`, or a list mixing them |
   | `with:` on a `uses:` task, as a value or nested in one | `$asset` |
   | a group's `with:` | `$asset`, passed on by `$arg` |
   | the `args` and `kwargs` of a called `$import` | `$asset` |
   | a timetable's `with:`, as a value or nested in one | `$asset` |

   - Under `with:`, `$asset` follows the rules of `$import` there: it does not make the field render, its result is marked literal if the field renders because of a `$t` elsewhere in it, and it is not a source to expand over, nor an item of a literal list being expanded. In a literal row of a `$expand` key, it follows the rules of a value under `with:`.
   - In `run:`, `$asset` is an error. A `run:` argument crosses the language boundary as JSON.
   - Other Dag- and task-level keys do not take `$asset`. A `$asset` mapping there, at any depth, is an error, and `$const` writes a literal one. This amends [ADR-0002](0002-python-values-and-callables.md) Decision 7 and [ADR-0007](0007-environment-variables.md) Decision 8, which keep such a mapping as a literal.
   - This amends [ADR-0002](0002-python-values-and-callables.md) Decision 8, which lists the markers allowed in `args` and `kwargs`.

4. **A task's `inlets` and `outlets` name assets with `$asset`, and still take `$import`.**
   - `$import` is passed on as before, including an object that is not an asset.
   - A single value or a list is accepted, and null means none. A condition (`all` or `any`) is an error, as is a plain string.
   - `{$arg: name}` may be the whole value or an item of the list, so a group can be given the assets its tasks read and write. The bound value must be valid in that place. This amends [ADR-0005](0005-task-groups.md) Decision 7, which makes `$arg` in a list item an error.
   - In a mapped group ([ADR-0006](0006-mapped-task-groups.md)), `{$arg: name}` on `inlets` or `outlets` is an error if `name` is a mapped argument. Its value is not known until the task runs, but `inlets` and `outlets` are needed when the Dag is built. An argument that is not mapped works as in an unmapped group.
   - A `run:` task takes them too, as the Language SDK ADR plans for stub tasks. This amends [ADR-0002](0002-python-values-and-callables.md) Decision 9, which does not allow them on a `run:` task.
   - This amends [ADR-0002](0002-python-values-and-callables.md) Decision 7 and [ADR-0007](0007-environment-variables.md) Decision 8, which say `inlets` and `outlets` take only `$import`.

5. **`schedule` takes an asset condition.** A condition is one of:

   | Condition | Triggers the Dag when |
   |---|---|
   | `{$asset: ...}` | the asset or alias is updated |
   | `{all: [...]}` | every condition in the list is met |
   | `{any: [...]}` | at least one condition in the list is met |
   | a list | the same as `all` |
   | `$import` | as the object it gives says; it must be an asset, a reference, an alias, or a condition |

   - `all`, `any`, and a list given as the whole `schedule` are not empty. An item of `all` or `any` is any of these forms except a list, so conditions nest to any depth.
   - `all` and `any` are the only key of their mapping.
   - A string is still a cron expression or preset, whether it is written or comes from `$envsub`. When a schedule string is not a valid cron expression or preset, the error suggests `$asset`.
   - `{uses, with}` and null keep their meaning.
   - This amends [ADR-0002](0002-python-values-and-callables.md) Decision 7 and [ADR-0007](0007-environment-variables.md) Decision 8, which do not recognize `$asset` or `$import` on `schedule`.

6. **`{assets: ...}` is the full form of an asset schedule**, with options beside the condition:

   ```yaml
   schedule:
     assets:
       - {$asset: {name: orders}}
       - {$asset: {name: customers}}
     or_time: "0 3 * * *"
   ```

   - `assets` is a condition. A condition written directly as the `schedule` is short for `{assets: <condition>}`.
   - `or_time` also runs the Dag on a time schedule, as `AssetOrTimeSchedule` does. `and_time` runs it on a time schedule only once the condition is met, as `AssetAndTimeSchedule` does. At most one of them may be set.
   - Each takes a cron expression, a preset, or a timetable as `{uses, with}`, and may not be null. A string means what it means as the whole `schedule`. This differs from the Language SDK ADR, whose built-ins take a timetable there.
   - `batch_asset_events` is a boolean passed to the asset timetable. It may not be set with `and_time`.
   - Any other key is an error.

7. **A timetable's `with:` recognizes `$asset`**, so a custom timetable can be given assets:

   ```yaml
   schedule:
     uses: my_pkg.timetables.QuorumTimetable
     with:
       assets: [{$asset: {name: a}}, {$asset: {name: b}}]
       quorum: 2
   ```

   It gives one asset, reference, or alias. `all` and `any` there stay literal mappings. This amends [ADR-0002](0002-python-values-and-callables.md) Decision 7 and [ADR-0007](0007-environment-variables.md) Decision 8, which do not recognize `$asset` in a timetable's `with:`.

8. **A declared asset's `watchers` is a list of `{name, trigger}`.**

   ```yaml
   assets:
     - name: inbox
       watchers:
         - name: new_file
           trigger:
             $import: my_pkg.triggers.NewFileTrigger
             kwargs: {path: /data/inbox}
   ```

   - `name` is a string, unique among the asset's watchers.
   - `trigger` is a called `$import` that returns a `BaseEventTrigger`. A call without arguments is written with `args: []`.
   - Only a declaration has watchers. `$asset` cannot add them to an asset defined elsewhere. An asset given by `$import` has the watchers of the object.

9. **The syntax is added in format version 2027-02-28.**
   - `assets:`, the asset forms of `schedule:`, and `$asset` under `with:`, in `args` and `kwargs`, and on `inlets` and `outlets` were all errors before, so adding them does not change what an existing document means. Neither does allowing `inlets` and `outlets` on a `run:` task, where they could only be null.
   - A Dag- or task-level key, or a timetable's `with:`, in an older document can hold a literal mapping whose `$` key is `$asset`. When the format version change upgrades an older document, it wraps each such mapping in `$const`, as [ADR-0007](0007-environment-variables.md) Decision 10 does for `$envsub`.

## More examples

```yaml
assets:
  - name: orders
    uri: {$envsub: "s3://${BUCKET}/orders"}
    extra: {owner: data-team}
  - s3://partner/feed
  - {$envsub: "s3://${BUCKET}/raw"}
  - alias: daily-exports
    group: sales
  - $import: my_pkg.assets.TableAsset
    kwargs: {name: analytics.orders}
```

```yaml
# Any of: an update to orders, or updates to both of the others.
schedule:
  any:
    - {$asset: {name: orders}}
    - all:
        - {$asset: {name: invoices}}             # defined elsewhere
        - {$asset: {uri: s3://partner/feed}}
```

```yaml
# An asset in operator arguments.
tasks:
  - id: wait
    uses: airflow.providers.standard.sensors.asset.AssetEventSensor
    with:
      asset: {$asset: {name: orders}}
      after: {$t: "{{ data_interval_start }}"}
```

```yaml
# A group given the asset its task writes.
tasks:
  - group: ingest
    with:
      target: {$asset: {name: orders}}
    tasks:
      - id: load
        uses: my_pkg.operators.LoadOperator
        outlets: [{$arg: target}]
```

## Consequences

- **A YAML Dag can be scheduled on assets**, without any asset being defined in Python.
- **An asset declared once is described once.** Its group, extra, and watchers are written in one item, and each use refers to it.
- **A misspelled name is not an import error.** `{$asset: {name: ordres}}` is a reference to an asset nobody defines, so a Dag scheduled on it never triggers. This is what a reference to an undefined asset does in Airflow generally. This holds even when a declared asset was meant.
- **A reference is not a full asset.** It holds only the name or URI it was written with, and no `extra` or `group`. Airflow's schedules, inlets, outlets, and `AssetEventSensor` accept one, but an operator that reads such an attribute from its argument needs a declared asset.
- **An undeclared alias resets the alias's group.** `{$asset: {alias: daily-exports}}` uses the default group, and Airflow stores the group from the last Dag parsed, so it replaces a group another document declares. A bare `AssetAlias` in Python does the same.
- **An asset that only reaches an operator argument is not registered**, unless the operator adds it to its inlets or outlets, as `AssetEventSensor` does. Another document cannot refer to it.
- **An outlet alias only declares that the task may emit through it.** Which assets an event goes to is decided by the task's code when it runs.
- **A watcher runs only if a Dag is scheduled on the declared asset itself.** Airflow keeps an asset's watchers active while an unpaused Dag's schedule contains the asset. A Dag that only lists it in `inlets` or `outlets` does not start them, and neither does another document that schedules on a reference to it. The document that declares a watcher therefore also needs to be scheduled on the asset.
- **Reuse across documents uses `$import`.** `assets:` is local to its document. An asset or trigger shared in full by several documents is defined once in the bundle.
- **DagFactory asset schedules translate.** URI strings in `inlets`, `outlets`, and `schedule` become items of `assets:` and references by URI. A list of datasets in `schedule` means all of them in DagFactory and becomes a list here, `&` and `|` strings become `all` and `any`, `datasets` with `timetable` becomes `assets` with `or_time`, and watchers become `watchers`.
- **Asset-producing Dags have no short form.** A Dag made with `@asset` is written as an ordinary Dag whose task has the asset in its `outlets`.
- **Asset events are read and written by task code**, so they need no syntax here. A `run:` task declares the assets it needs on `inlets` and `outlets`, as a `uses:` task does.
- **Partitioned schedules are left for a later decision, with room reserved.**
  - A timetable that produces partitions, such as `CronPartitionTimetable` or `PartitionedAtRuntime`, takes plain values, so `{uses, with}` covers it.
  - A schedule that consumes partitioned assets can add keys to the `{assets: ...}` form, as `or_time` does.
  - How an upstream asset's partition keys are mapped belongs to the consuming schedule, not to an `assets:` item, since two Dags can map one asset differently. A setting for one asset names it with `$asset`, in a list rather than as a mapping key.
  - Airflow does not yet support a partition mapper for an alias, or a partitioned schedule combined with a time schedule. Neither needs new syntax when it does.
- **`run:` arguments can take the same values later.** A reference or a declared mapping is plain data, which needs no Python to build.
- **Other additions fit beside what is here.** A deadline on an asset ([#77023](https://github.com/apache/airflow/pull/77023)) would be a key of an asset mapping by Decision 1. A `$` marker can refer to a watcher declared elsewhere in the document, and an `extends` key can reuse a template in an asset item, since both are errors today.

## Rejected Alternatives

- **Defining assets where they are used**, as a mapping on `inlets`, `outlets`, or `schedule`. One asset would be described in several places, which can disagree, and a definition could not be told apart from a reference to another document's asset.
- **A string as a reference**, as `outlets: [orders]` or `{$asset: orders}`. A string can be a name or a URI, and one asset's name can be another's URI. On `schedule`, it can also be a cron expression or preset. Under `with:`, it stays a string.
- **References without `$asset`**, as `{name: orders}`. It works where only an asset can be written, but not under `with:` or in the arguments of a call, where it is a literal mapping.
- **Requiring a declaration for every reference**, with another spelling for assets defined elsewhere. It would catch a misspelled name, but gives two ways to refer to an asset, and makes a document declare what it does not define.
- **`assets:` as a mapping keyed by name.** A URI-only asset would repeat its URI as the key, and a key cannot be `$envsub`. A key that is instead a local name, separate from the asset's, is a second identifier to keep track of.
- **An `id` to refer to a declared asset by**, for an asset whose name is built with `$envsub`. Repeating the `$envsub` in the reference needs no new concept.
- **Expression strings**, such as `"a & (b | c)"`. They need a grammar of their own, cannot hold a URI without quoting rules, and an editor cannot check them.
- **A time condition inside `any` or `all`**, in place of `or_time` and `and_time`. A time condition can only be at the top level, but conditions nest, so this form would suggest it can go at any depth. Python rejected the design mainly for this reason. It is also harder to read, and would unnecessarily differ from Python.
- **`extends` for asset items, or a top-level `watchers:` list**, now. A watcher usually serves one asset, so there is little to share within a document, and template merging does not suit a list of watchers. Both can be added later.
