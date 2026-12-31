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

# ADR-0007: Environment Variables

## Status

Accepted

## Context

A Dag deployed to several environments, such as development, staging, and production, often differs between them only in a few values: a bucket name, a connection id, a region. In a Python Dag file, top-level code reads them from `os.environ`. A YAML document cannot run code, so it needs another way to read them.

DagFactory supports this, and its Dags rely on it widely. It runs `os.path.expandvars` over the raw file text before loading it as YAML, so:

- a variable can appear anywhere, including inside a string (`s3://${BUCKET}/raw`), a key, a task id, or the Dag id (`etl_${ENV}`);
- the result is typed by YAML afterwards, so `retries: ${RETRIES}` becomes an integer and a value of `on` becomes `true` (YAML 1.1);
- a variable that is not set is left in the text as written, without an error;
- a variable's value is parsed as YAML text, so it can inject structure into the document.

This ADR adds a value marker, `$envsub`, which substitutes environment variables into a string when the Dag is built:

```yaml
tasks:
  - id: load
    uses: my_pkg.operators.LoadOperator
    with:
      path: {$envsub: "s3://${BUCKET}/raw"}
      region: {$envsub: "${REGION:-us-east-1}"}
```

**The substitution happens at parse time, and its result can be stored in the serialized Dag.** This is the main difference from templating with `$t`, which renders when the task runs. It is deliberate: DagFactory substitutes when the file is parsed, and its Dags depend on that, for example to give a Dag id per environment. It also has security implications, which Decisions 5 and 11 address.

## Decision

1. **`$envsub` gives its operand, a string, with environment variables substituted.**
   - `${NAME}` is replaced by the value of the variable `NAME`.
   - `${NAME:-default}` is replaced by the value of `NAME` if it is set and not empty, and by `default` otherwise, as in a POSIX shell and Docker Compose.
   - Any other text is kept as written. A `$` not followed by `{`, such as in `$5` or `$NAME`, is literal, so no escape is needed.
   - A name is a letter or underscore followed by letters, digits, and underscores. A default is plain text: it cannot contain `{` or `}`, and it cannot reference another variable.

2. **Anything else is an error, so the syntax can grow.**
   - A `${` that does not start a reference in one of the two forms is an error, such as `${NAME:?message}`, `${NAME-default}`, or a nested `${A:-${B}}`. These forms are reserved for later, so adding them does not change what an existing document means. A literal `${` cannot be written in the operand; a plain value is used instead.
   - A `$` not followed by `{` is not reserved. Decision 1 makes it literal, so `$NAME` or `$$` cannot gain a meaning, as in a POSIX shell or Docker Compose, without a format version change that rewrites existing documents.
   - An operand that references no variable is an error, so `{$envsub: REGION}` or `{$envsub: "$REGION"}`, written for `${REGION}` by mistake, is caught. A string without variables is written as a plain value.
   - The marker has no options. A key beside `$envsub` is an error, so options can be added later.

3. **Airflow parses the operand itself.**
   - The parser implements exactly the syntax of Decisions 1 and 2, and adds no dependency. This syntax is the contract documents rely on.

4. **A variable that is not set, and has no default, is an error.**
   - It is reported as a Dag import error that names the variable. This differs from DagFactory, which leaves the text as written.

5. **`$envsub` substitutes at parse time, and the result can be stored in the serialized Dag.**
   - It is evaluated when the Dag is built, every time the file is parsed, not when the task runs. This differs from `$t`, whose template is stored and rendered on the worker when the task runs.
   - The serialized Dag holds the substituted value, not the reference, wherever the value reaches it: a Dag- or task-level key that serialization keeps, a field the operator templates, or a mapped task's arguments. There it is stored in the metadata database, kept in each Dag version, and sent to every component that reads the serialized Dag, including the API server, which shows it in the UI and the API to anyone who can view the Dag. An argument serialization does not keep, such as a plain `bash_command` on an unmapped `uses:` task, is not stored. Which arguments are kept is a detail of serialization that can change, so a document cannot rely on a value staying out of it.
   - The choice is deliberate to match DagFactory.
   - It is evaluated before anything that uses its value, such as merging `extends` and checking task references, so a substituted string works wherever the same string written in the document would.
   - The environment is the one of the process that parses the file: the Dag processor, a worker that parses the file to run a task or a callback, and any other component that parses Dag files. The variables a document reads must have the same values in all of them. Otherwise, the Dag a worker builds can differ from the one the scheduler planned. A different `dag_id` or task id means the worker cannot find the task it was sent to run, and the task fails. A different argument means the task runs with a value other than the one the serialized Dag shows.

6. **The result is a literal.**
   - A variable's value is never parsed as YAML, so it cannot inject structure.
   - `$envsub` does not make a field render. If the field renders because of a `$t` elsewhere in it, the resulting string is marked literal, as a `$const` value is, so a `{{` in a variable's value is not rendered as a template. To render it, the author wraps the `$envsub` in `$t` (Decision 9).
   - In the arguments of a called `$import`, an `$envsub` result counts as a plain YAML value for [ADR-0004](0004-templated-objects.md) Decision 3, so a notifier does not render a `{{` that came from a variable.

7. **A string from `$envsub` is converted to the type its argument expects.**
   - Under `with:` on a `uses:` task, in a Dag- or task-level key, in a timetable's `with:`, in a group's display arguments, and in the arguments of a called `$import`, the string is converted against the annotation of the parameter it binds to: the `__init__` of the operator, `DAG`, timetable, or `TaskGroup` class, or the signature of the called function. Dates, datetimes and durations are converted as they already are. Integers, floats and booleans are added for `$envsub` results: the string is read as a JSON boolean or number, ignoring letter case, so a `bool` annotation accepts `true` or `True` but not `yes` or `1`, and an `int` or `float` annotation accepts `3` but not `007` or `1_000`.
   - An argument that a class does not name, but passes on through `**kwargs`, binds to the parameter of the first class in its method resolution order whose `__init__` names it. For example, `soft_fail` on `FileSensor` binds to `BaseSensorOperator`'s `soft_fail: bool`. A parameter without an annotation, or annotated as `Any`, says nothing about the value, so the lookup continues past it: `TimeDeltaSensorAsync` takes a bare `delta`, and `TimeDeltaSensor` annotates it as `timedelta | int`. Otherwise the closest annotation is used, whether it is narrower or wider than an ancestor's, since the closest class receives the value first. For example, `PubSubPullSensor` narrows `poke_interval` to `float` and uses the value as a number, so a duration string there is not converted to a `timedelta`. Dates, datetimes and durations are looked up the same way, also for a plain YAML value.
   - A class whose `__init__` is generated from its fields is converted by the fields' types. A dataclass's `__init__` keeps each field's annotation, so nothing more is needed. An attrs class's `__init__` drops the annotation of a field with a converter, unless the converter annotates its argument, so for such a parameter the field's type, as `attrs.fields()` gives it, is used instead. For example, `DAG`'s `max_active_runs` is converted to `int`, and `fail_fast` to `bool`. Where the converter annotates its argument, `__init__` carries that annotation, and it is used even if it differs from the field's type: it is what the call accepts, and the converter turns it into the field's type.
   - An annotation that names several types, such as `timedelta | float`, tries each conversion it names: dates, datetimes and durations first, then booleans, integers and floats. The first that parses the string wins, so `"5m"` gives a `timedelta` and `"300"` a `float`. If none parses, the string is kept when the annotation admits `str`, and is an error otherwise. So `"2024-01-01"` given to `logical_date: str | datetime | None` gives a `datetime`, as the same string written in the document does (Decision 5).
   - The string is kept as it is where there is no annotation to convert against: a parameter for which the lookup finds only missing annotations or `Any`; an annotation that names none of these types, such as `str`; and an argument no class in the method resolution order names. Only the whole value of an argument is converted. An `$envsub` nested in a list or mapping, such as an item of `op_kwargs`, stays a string. An item of a literal list being expanded, and a value of a literal `$expand` row, are each one instance's whole value, so an `$envsub` there is converted as it would be on the argument itself.
   - Only a string from `$envsub` gets the integer, float and boolean conversion. A plain YAML value is already typed by YAML, and is passed as before.
   - A string given in a group's `with:` and read with `$arg` is converted against the parameter of the task it reaches, not at the group.
   - Under `run:`, the string is passed as a string. A handler parameter of another type, such as an `int` in Go, fails when the task runs. The handler takes a string and converts it itself.

8. **`$envsub` is recognized wherever the document's grammar reads a value, except where it cannot be.**
   - This covers an argument under `with:` or `run:` or a value nested in one, `dag_id`, string operands and options of other markers (Decision 9), and more. For example, `dag_id: {$envsub: "etl_${ENV}"}` gives one Dag id per environment.
   - The exceptions are where a marker cannot be read. `$schema` selects the format version before any marker is read. A mapping key, such as a template name, cannot be a marker. The operand of `$const` is literal by definition, so `{$const: {$envsub: ...}}` is a literal mapping. The operand of `$arg` names a binding in the document, so an `$envsub` in it is an error, as [ADR-0005](0005-task-groups.md) Decision 7 already says.
   - It also covers the value of any Dag- or task-level key and of a timetable's `with:`, or a value nested in one, such as `schedule`, `tags`, `owner`, or `retries`. These places otherwise take their values without markers. There, `$envsub` and `$const` are the only markers recognized, except on the keys the next bullets name. The others keep their current treatment, and recognizing `$import` there is still left to the format version change [ADR-0002](0002-python-values-and-callables.md) defers. This amends ADR-0002 Decision 7, which says these keys take their values without markers. [ADR-0010](0010-python-values-in-more-places.md) amends this bullet: it recognizes `$import` in these places and reserves every `$` key there.
   - The `on_*_callback` keys and a task's `inlets` and `outlets` take only `$import` or a list of it ([ADR-0002](0002-python-values-and-callables.md) Decisions 7 and 9). There, an `$envsub` may appear only inside the `$import`'s `args` or `kwargs`, or give its import path (Decision 9).
   - The Dag's `doc_md` takes a string or `$f`. It also takes `$envsub` and `$const`, and `$f` over `$envsub` reads a file whose path comes from the environment. A string from `$envsub` is used as written, even one that ends in `.md`, as a plain string is. A group's `doc_md` takes the same ([ADR-0005](0005-task-groups.md) Decision 5). A task's takes no `$f`, so `$envsub` and `$const` are the only markers there.
   - It also covers a group's `group:` id and its display arguments (`tooltip`, `group_display_name`, `doc_md`, `ui_color`, `ui_fgcolor` and `prefix_group_id`), as for a task's `id` and its task-level keys: `$envsub` and `$const` are recognized there, besides the `$f` a `doc_md` takes. This amends [ADR-0005](0005-task-groups.md) Decision 5, which rejects a marker in a display argument because a task's task-level arguments rejected one.

9. **`$envsub` combines with other markers as a plain string would.**
   - In the arguments of a called `$import`, `$envsub` is allowed anywhere, as `$const` and `$f` are. This adds `$envsub` to the list in [ADR-0002](0002-python-values-and-callables.md), Decision 8.
   - `$t` over `$envsub` is a template built from the environment. The substitution happens at parse time, the serialized Dag holds the result as the template, and it renders when the task runs. It is allowed wherever `$t` is, and follows its rules. A variable's value becomes part of the template, so Jinja syntax in it, such as `{{`, is rendered; a value without Jinja syntax renders to itself.
   - `$f` over `$envsub` reads a file whose path is built from the environment. Like any `$f`, the file is read when the Dag is built.
   - Likewise, an `$envsub` can give the task id of `$x` or the import path of `$import`.
   - `$envsub` is not a source to expand over ([ADR-0001](0001-task-mapping-authoring-interface.md), Decision 2), since its result is a string. In a literal list being expanded, or a literal row of a `$expand` key, an item may be an `$envsub`: it is resolved when the Dag is built, before the list is expanded. This amends [ADR-0001](0001-task-mapping-authoring-interface.md) Decision 2, whose list items are literal values, and Decision 5, where a marker in a row works only on a templated field, or as a top-level `$x` under `run:`.

10. **The syntax is added in the first unreleased format version.**
    - At the time of writing, that is `2027-02-28`.
    - Under `with:` and `run:`, and where the format takes a string, such as `dag_id`, a task's `id`, or a marker's operand, an `$envsub` mapping was an error before, so recognizing it is an addition. The same holds for a group's `group:` id and display arguments, where any marker was an error.
    - In a Dag- or task-level key and in a timetable's `with:`, an older document can hold a literal mapping whose `$` key is `$envsub`, or, in a timetable's `with:`, `$const`. When the format version change upgrades an older document, it wraps each such mapping in `$const`, so the document keeps its meaning. In Dag- and task-level keys, `$const` was an error before, so recognizing it there is an addition.

11. **The documentation of `$envsub` opens with a prominent warning.**
    - When the marker is implemented, its section of the YAML Dag documentation starts with a warning admonition, not a note further down. It states that the substitution happens at parse time; that the substituted value can be stored in plain text in the serialized Dag and the metadata database, kept in Dag version history, and visible in the UI and API to anyone who can view the Dag, and must be assumed to be; that it is not masked; that this differs from `$t`, which renders when the task runs; and that secrets therefore belong in Connections and Variables, read at run time, never in `$envsub`. The warning shows the run-time equivalent: a secret kept in an environment variable is exposed to workers as an Airflow Variable, such as `AIRFLOW_VAR_API_KEY`, and read with `{$t: "{{ var.value.api_key }}"}`, which is resolved when the task runs and masked in logs.
    - The section then documents the syntax of Decisions 1 and 2, and the conversion of Decision 7, including each case where the string is kept as a string.

## More examples

```yaml
# DagFactory:
#   etl_${ENV}:
#     tasks:
#       copy:
#         operator: my_pkg.operators.CopyOperator
#         source: s3://$BUCKET/raw
#         retries_on_conflict: ${CONFLICT_RETRIES}
$schema: https://airflow.apache.org/schemas/dag/2027-02-28.json
dag_id: {$envsub: "etl_${ENV}"}
tasks:
  - id: copy
    uses: my_pkg.operators.CopyOperator
    with:
      # DagFactory's $BUCKET is written with braces.
      source: {$envsub: "s3://${BUCKET}/raw"}
      # Converted to int, as CopyOperator annotates the argument.
      retries_on_conflict: {$envsub: "${CONFLICT_RETRIES:-3}"}
```

```yaml
# Dag- and task-level keys, and a timetable's arguments.
schedule:
  uses: airflow.timetables.trigger.CronTriggerTimetable
  with:
    cron: {$envsub: "${ETL_CRON:-0 3 * * *}"}
    timezone: UTC
tags: [etl, {$envsub: "${ENV}"}]
tasks:
  - id: copy
    uses: my_pkg.operators.CopyOperator
    owner: {$envsub: "${TEAM}"}
    # Converted to int, as BaseOperator annotates the argument.
    retries: {$envsub: "${RETRIES:-2}"}
```

```yaml
# In the arguments of a call.
with:
  client:
    $import: my_pkg.clients.make_client
    kwargs:
      endpoint: {$envsub: "https://${API_HOST}/v1"}
```

```yaml
# A "$" without "{" is literal: this gives "$5 per GB" when UNIT is GB.
with:
  label: {$envsub: "$5 per ${UNIT}"}
```

## Consequences

- **DagFactory variables in strings under task arguments and in the Dag id migrate mechanically.** `os.path.expandvars` knows only `$NAME` and `${NAME}`, with no defaults, so `${NAME}` covers every reference it substitutes. Each string that contains a variable is wrapped in `{$envsub: ...}`, and each `$NAME` in it is written `${NAME}`. Where DagFactory relied on YAML to type the value, the annotation of the argument gives the type instead, where there is one (Decision 7).
- **A value with no annotation to convert against stays a string, so a migration checks each one.** A parameter without an annotation, such as `FileSensor`'s `recursive=False`, receives `"false"` from `{$envsub: "${RECURSIVE}"}`, and Python treats that string as true. Where such a value must vary by environment, a function called with `$import` converts it, with the `$envsub` as its argument.
- **A `run:` task cannot take a typed value from `$envsub`.** Its handler receives a string, so a parameter that needs another type is declared as a string and parsed in the handler.
- **A `$` meant for the task at run time is left unwrapped.** DagFactory expands every set variable in the file, including one in a shell command, such as `$HOME` in a `bash_command`, that was meant for the shell. A plain string in the YAML format is never expanded, so the migration wraps only the strings whose variables were meant to be read when the Dag is built.
- **A string cannot mix a build-time variable with a shell `${...}`.** In `{$envsub: "cp ${FILE%.csv} s3://${BUCKET}/"}`, `${FILE%.csv}` is a reserved form and an error, where DagFactory left it as written because it was not a variable it could expand. A shell `${NAME}` would instead be substituted when the Dag is built. The build-time value is passed to the command another way, such as through `BashOperator`'s `env:` (`env: {BUCKET: {$envsub: "${BUCKET}"}}`), and the command stays a plain string the shell expands.
- **Many DagFactory variables locate files and need no `$envsub`.** DagFactory's own examples mostly use a variable for the directory of a file, such as `python_callable_file: $CONFIG_ROOT_DIR/print_hello.py`, a callback file, or an included configuration file. In the YAML format, code is referenced by import path with `uses:` or `$import`, resolved from the bundle, and `$f` reads a file relative to the document.
- **DagFactory variables in Dag- and task-level keys and timetable arguments migrate too**, such as `schedule`, `tags`, `owner`, or `retries`. DagFactory's `default_args` have no direct equivalent: their keys move to a task template used with `extends`, where `$envsub` works as on the task.
- **`$const` becomes usable in Dag- and task-level keys, a timetable's `with:`, and a group's id and display arguments**, as the escape the format version change needs. It can also be written by hand, for a literal mapping whose `$` key would otherwise be read as `$envsub`.
- **A DagFactory Dag that injects structure through a variable has no equivalent.** Such a Dag is rewritten, for example as one document per environment, or with the varying structure in a function given with `$import`.
- **A DagFactory Dag that relies on unset variables being left as text now fails to import.** The reference gives a default, such as `${NAME:-}` for an empty string, where that was intended.
- **A required variable cannot carry its own error message, and a variable set to an empty string cannot be kept over a default.** Both are reserved forms in Decision 2, `${NAME:?message}` and `${NAME-default}`, and can be added later with their POSIX meaning.
- **A substituted value can be stored in plain text, and is then visible to anyone who can view the Dag.** Whether it is depends on where it is used (Decision 5), so a Dag author treats every value as exposed. It can be in the serialized Dag in the metadata database, in every Dag version that holds it after the variable changes, and in the UI and API. It is not registered with the secrets masker, so it is not masked. A Dag author who names a variable therefore publishes its value to every viewer of the Dag, and Airflow does not stop it; the author decides what to expose. Secrets belong in Connections and Variables, read when the task runs, for example with `$t` and `{{ var.value.name }}`. The documentation says so prominently (Decision 11).
- **Changing a variable's value changes the Dag.** Where the value reaches serialization, the next parse creates a new Dag version. A change to `dag_id` creates a different Dag, and the old one stops being parsed. A variable used only in an argument that is not serialized creates no new Dag version.
- **Environments that differ between components give inconsistent Dags.** Airflow does not check that the Dag processor and workers see the same values. A worker builds the task from the file, not from the serialized Dag, so it reads its own environment. A deployment sets the variables for every component that parses Dag files, including parsing that runs on workers.

## Rejected Alternatives

- **Expanding variables in the raw file text, as DagFactory does.** A value can inject structure, the result cannot be checked against the schema the document names, and an editor or linter sees a document other than the one that runs.
- **Naming the marker `$env`.** In most tools, `env` names a lookup by key, such as `os.environ["NAME"]` or OmegaConf's `${oc.env:NAME}`, so `{$env: "s3://${BUCKET}/raw"}` reads as a variable named `s3://${BUCKET}/raw`. `$envsub` says both where values come from and that they are substituted into a string. `$sub`, after CloudFormation's `Fn::Sub`, does not say where values come from; `$envsubst`, after GNU `envsubst`, is harder to read; `$interpolate` is long and does not say where values come from either.
- **A separate marker for one whole variable, such as `{$env: NAME}`.** `{$envsub: "${NAME}"}` already gives one variable, so a second marker adds a spelling without adding a capability.
- **Docker Compose's full interpolation syntax**, with `$NAME`, `$$`, `${NAME:?message}`, `${NAME-default}`, `${NAME:+alt}` and nested defaults. DagFactory's `expandvars` has no defaults, so the two forms of Decision 1 cover what its Dags need. The other `${...}` forms stay errors, so they can be added later. `$NAME` and `$$` cannot, since they are literal (Decision 1).
- **Parsing a value that is exactly one variable as a YAML scalar**, as DagFactory's result is typed. It brings back YAML 1.1 rules, such as `on` and `no` as booleans, and makes the type of a value depend on the environment rather than on the argument it is given to.
- **A `:-` that keeps an empty value.** An empty variable in a deployment is almost always one that was not configured, and keeping it gives a broken value, such as `s3:///raw`, where the default was meant. It also differs from what shell and Docker Compose users expect.
- **Leaving an unset variable as text, or substituting an empty string.** The Dag is built with a broken value, such as `s3:///raw`, and fails, if at all, when the task runs.
- **Substituting when the task runs, as `$t` renders**, for example with a Jinja function that reads the environment. It would keep values out of the serialized Dag, but it cannot set `dag_id` or any value needed before a task runs, and it does not match DagFactory, whose Dags expect the values when the file is parsed. A run-time lookup can be added separately; it does not replace parse-time substitution.
- **An allow-list of readable names**, in a new configuration section or as a keyword argument of the YAML importer, with `AIRFLOW__` names denied. `{$import: os.getenv, args: [NAME]}` reads any variable without it, so it would look like a security control without being one. If a guard against mistakes is wanted later, it can be added as an importer keyword argument, which `dag_importer_configs` and a bundle's `importers` already pass, without changing any document that works today.
- **Deferring Dag- and task-level keys and timetable arguments to the version change for `$import`**, as ADR-0002 does. DagFactory Dags use variables there widely, and a `$const` wrap during the version change keeps older documents' meaning, so `$envsub` does not need to wait.
