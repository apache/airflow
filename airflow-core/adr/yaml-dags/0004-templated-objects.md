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

# ADR-0004: Templated Objects

## Status

Accepted.

## Context

A templated object is one that renders its own templates. It lists the attributes it renders in `template_fields`, and renders them, with the context of the task or run, before it does its work. An operator is a templated object, and renders when the task starts. Internally, Airflow implements such objects through the base class `Templater`.

The YAML importer already applies one rule to operators, which are a kind of templated objects. Values are literal by default, only a value marked with `$t` renders, and `$t` is allowed only on a field in `template_fields`. The importer enforces it by trimming the operator's `template_fields`, which works because each key under `with:` is an argument named after the field it sets.

[ADR-0002](0002-python-values-and-callables.md) adds `$import`, which can construct any Python object, templated objects included. Airflow has three main kinds of templated object: operators, notifiers, and triggers. In a YAML Dag, the common case is a notifier. Operators are constructed through a task's `uses:` instead, and triggers are usually constructed by an operator while its task runs rather than by the Dag author.

A notifier sends a message when a callback fires, and the message is usually a template. Each notifier lists its message and destination in `template_fields`, and renders them every time it is called, just before it sends:

```yaml
on_failure_callback:
  $import: airflow.providers.slack.notifications.slack.SlackNotifier
  kwargs:
    slack_conn_id: slack
    channel: "#etl"
    text: {$t: "{{ ti.task_id }} failed"}
```

Here `slack_conn_id`, `channel`, and `text` are all in `SlackNotifier`'s `template_fields`. Only `text` is marked `$t`, so only it should render.

Trimming `template_fields`, as the importer does for operators, does not work for an `$import` result. The operand may be the notifier class, or a factory function that passes some arguments on to a notifier, transforms others, and adds templates of its own. The importer cannot see which argument ends up in which field.

## Decision

1. **A templated object constructed with `$import` follows the same rule as an operator.** Values are literal by default, only a value marked with `$t` renders, and a `$t` must reach one of the object's `template_fields`. This ADR specifies how the importer enforces that for an `$import` result. It covers notifiers (`BaseNotifier`). An `$import` result is a templated object that renders itself if it is a `Templater`, the base class of notifiers and triggers. A trigger is not covered yet: `BaseTrigger` sets `template_fields` to `()` when it is built and fills them in later from its task, so the importer finds none and `$t` in its arguments is an error. An operator cannot be: ADR-0002 Decision 7 rejects an `$import` that returns one.
   - An object that has `template_fields` but does not render itself is rendered only by an enclosing templated operator field, which never renders into an `$import` result (ADR-0002, Decision 7). It is not covered here, and `$t` in its arguments is an error.
   - An object nested in a template field is walked and rendered whether or not it is a `Templater`, as Airflow does for any object that has `template_fields`. A `$t` in the arguments of the `$import` that builds it is an error, since only a `Templater` result is covered.

2. **`$t` is allowed in the arguments of a called `$import` that returns a templated object.** Under any other call, `$t` is an error (ADR-0002, Decision 8). The object renders itself, so this holds wherever the `$import` appears: on a callback key, or under an operator field whether or not the operator templates it.

3. **The importer post-processes the result after the call.** It walks each of the object's `template_fields` along the path Airflow's rendering takes: strings, lists, tuples, dicts, sets, and nested objects with `template_fields`. For each string it finds:
   - a string that is the same object as one the document passed to the call or to a call nested in it, other than a `$t` source, is marked literal, so it does not render. That is a plain YAML value, the text of a `$f` file, a `$const` value, or the string a nested `$import` returned;
   - a string that is the same object as a `$t` source passed to the call renders;
   - any other string was produced by Python code, such as a template written in a factory, and renders as it would in Python.

   An entry the document did not set keeps the object's own default and renders as in Python. Constructing the class directly and calling a factory follow the same rule.

4. **A `$t` that reaches no templated field unchanged is an error.** After post-processing, a `$t` source that was not found in any of the object's `template_fields` is reported, naming the argument, as a Dag import error.
   - The usual fix is to remove `$t`. A plain value is already literal, so the value is passed as written either way.
   - The message also covers a callee that builds a new string from the value, such as `f"[{team}] {text}"`. That string is not the `$t` source, so the check fails, but it renders without `$t` (see Consequences). For example: "the `$t` value of `text` does not reach a templated field unchanged; if the callee builds a new string from it, that string renders without `$t`."
   - To pass a mapping with a `$t` key as the value itself, wrap it in `$const`.

5. **Values are marked literal in place.** The importer replaces the matching value on the object itself, as rendering does. Nothing is copied, and `template_fields` is not changed.
   - A collection is rebuilt, as rendering does, and assigned to the attribute it came from. A list, tuple, dict or set that the document passed in is replaced, not changed.

## Examples

```yaml
# Constructing the class: channel stays literal, text renders.
on_failure_callback:
  $import: airflow.providers.slack.notifications.slack.SlackNotifier
  kwargs: {slack_conn_id: slack, channel: "#etl", text: {$t: "{{ ti.task_id }} failed"}}

# A factory that passes text on unchanged: text stays literal.
on_failure_callback:
  $import: my_pkg.alerts.team_slack
  kwargs: {team: etl, text: "{{ ti.task_id }} failed"}
```

A notifier passed to an operator renders when it is called, not when the task starts:

```yaml
- id: send
  uses: airflow.providers.standard.operators.python.PythonOperator
  with:
    python_callable: {$import: my_pkg.send}
    op_kwargs:
      notifier:
        $import: airflow.providers.slack.notifications.slack.SlackNotifier
        kwargs: {slack_conn_id: slack, text: {$t: "{{ ds }} done"}}
```

`op_kwargs` does not render into the notifier (ADR-0002, Decision 7). If `send` calls `notifier(context)`, the message contains the rendered date. If it reads `notifier.text` directly, it gets the template.

## Consequences

- **Literal by default holds for values passed through unchanged.** If a callee derives a new string from a plain YAML value, such as `f"[{team}] {text}"`, the result renders, and the YAML text in it renders too. The importer cannot follow a value once it has been transformed.
- **A nested object's own arguments count as the document's.** An outer call does not see the arguments of a call nested in it, so the importer remembers the strings the document passed to the calls nested in it, until the outermost call returns. A string found in the outer object that matches one of them is literal. A value one `$import` was given is not taken for the document's in another.
- **An `ObjectStoragePath` in a template field renders.** The importer marks only strings literal. An `ObjectStoragePath` is built by code, even from a string the document gave, so its path renders as in Python.
- **Matching is by object identity.** CPython shares the empty string and one-character strings, so a constant in the callee could match a YAML value. Neither can contain a template, so this changes nothing.
- **A YAML anchor used both as a plain value and as a `$t` operand stays literal as the plain value.** `$t` wraps its operand in a new string, so only the `$t` use renders.
- **A file named by a template extension is read as in Python.** An object reads a file for a field string that ends in one of its `template_ext`, when it is constructed. That happens before the importer marks values literal, so a literal value ending in a template extension is read as a file, and a `$t` one is read when it renders. The importer does not change `template_ext`, as it does for operators.
- **A literal value holds a wrapper until the object renders.** Code that reads a templated field before the object renders, such as before calling a notifier, sees a literal marker instead of the string. The object unwraps it when it renders. A notifier unwraps the values it adds to the render context.
- **A templated object nested in a templated operator field differs from Python.** In Python, the operator also renders the nested object when the task starts. Here it renders only when it renders itself, as a notifier does when called.
- **An object shared by several places in one file is changed in all of them**, since values are marked in place. A templated object already renders in place, so a shared instance behaves the same way in Python. The Dag processor parses each file in its own process, so no instance is shared across files.

## Rejected Alternatives

- **Trimming the object's `template_fields`**, as the importer does for operators. It works only when the operand is the class, since a factory's parameters need not match the object's fields, and it cannot keep one entry of a list literal while another renders.
- **Copying the object before changing it.** Rendering already changes the object in place, so a copy protects nothing that rendering would not change anyway.
- **Rejecting `$t` in a factory's arguments.** A `$t` value that the factory passes on does render, so rejecting it would make users drop the marker from a value that renders.
- **Letting an enclosing templated field render into the object**, as Python does. A notifier would then render twice, at task start and when called, and a `$t` inside an `$import` would make its enclosing field render, which ADR-0002 rules out for every other object.
