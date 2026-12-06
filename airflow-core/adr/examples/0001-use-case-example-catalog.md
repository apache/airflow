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

# ADR-0001: Organize the example Dags around the problems users have

## Status

Proposed.

## Context

**Users want better examples.** In the 2024 and 2025 user surveys, "examples, how-to, documentation" is the
top thing people want improved (42.6% and 39.8%), and in 2025, 28% have used Airflow for less than a year.
Three quarters use it for ETL for analytics and more than half for ETL for business operations, and the public
case studies show real jobs as a few patterns put together: fetch and retry, fan out per group, start when
data lands, redo past periods, wait for a long job. (Numbers are counted from the published raw responses for
[2024](https://airflow.apache.org/data/survey-responses/airflow-user-survey-responses-2024.csv.zip) and
[2025](https://airflow.apache.org/data/survey-responses/airflow-user-survey-responses-2025.csv.zip), out of
the people who answered each question.)

**Today's examples are organized by feature.** `airflow-core` has 49 files with example Dags and the standard
provider 22, almost every one showing one feature (`example_branch_operator`,
`example_short_circuit_operator`). That helps if you know the feature's name. A new user knows their problem,
not which operator solves it, and the tags don't help: every example is tagged `example`, and the rest mostly
name features.

**We already have a plan.** The
[Examples Refurbish](https://cwiki.apache.org/confluence/display/AIRFLOW/Examples+Refurbish) plan, accepted in
2025, already settles a lot. The examples tell one story, about Tailwind, a wind park company (#52478–#52483;
measurement correction is merged in #66257). There should be 20 to 30 of them, each in a TaskFlow and a classic
version where possible, and the plan says what happens to each existing example file. It also sets the
"Technical Excellence" rules and the tags, moves the test Dags out of the examples (#52475), and moves
provider-specific examples to their providers.

This ADR builds on that plan and doesn't change it. It covers what the plan leaves open: how the examples are
grouped and in what order to read them, a rule that lets the bigger Dags combine features the reader has
already seen (the review checklist's "single feature or concept" rule doesn't allow that today), how each
example is tested, and how the Go, TypeScript and Java SDKs follow the same list.

**In the Go and TypeScript SDKs, the examples are also the e2e fixtures.** The tests assert on the examples'
exact task IDs, XComs and logs, so the tasks are named for the tests (`north`, `south`), and an example can't
get easier to read without breaking a test. Java already keeps its test Dags in `airflow-e2e-tests/`, #52475
plans the split for Python, and #77731 for Go.

**Python goes first.** This ADR sets the structure with the Python examples; the language SDKs then follow the
same list as far as their features allow.

## Decision

### What the examples are

1. **You find an example by the problem it solves.** Each example opens with who has the problem and what
   they want, e.g. "every night, fetch yesterday's readings". Tasks are named after what they do
   (`fetch_readings`, not `task_1`). The features it uses go in its docs and tags, so you can still look one
   up by feature. Tags follow Examples Refurbish (`example`, the provider's name outside the standard
   provider, feature tags from a short list we keep), plus the language:
   `["example", "<language>", "<feature>", ...]`.
2. **Three levels.**
   - **Basics**: one problem, exactly one new concept.
   - **Scenarios**: one team's whole job, built only from concepts the basics introduced.
   - **Storylines**: several teams' scenarios chained through assets, showing how the company runs.

   Every example says what to read first. A storyline may add one concept that only shows up across teams,
   such as waiting for several assets.
3. **The list of problems comes first; the story only names things.** Each entry is a problem many users have,
   like "set bad records aside". Tailwind, as Examples Refurbish decided, gives it names and data, nothing
   more. The data is worked out while writing each example. When several Dags share an asset, such as the
   readings, the first example that uses it picks the name and the others reuse it. The smoke tests check
   that every asset an example waits for is updated by some example, so a misspelled name fails CI.
4. **The survey sets the priorities.** ETL gets covered first and gets the most entries; MLOps, GenAI and
   infrastructure get at least one entry each.
5. **We only teach what Airflow is for**: batch work that runs on a schedule, when data changes, or when
   someone starts it. Reacting to one event within seconds belongs in an application or a message queue; for
   that kind of work we show its batch part ([appendix B](#appendix-b-what-is-not-an-example)).
6. **[Appendix A](#appendix-a-the-starting-list) is the starting list.** It has 29 entries, inside the 20 to
   30 that Examples Refurbish set. After this ADR is merged, the list changes without a new ADR. Whether it
   then lives in the examples' README or on the wiki is still being discussed on the dev list.

### How an example is written

7. **One example, one place to look.** An example is the smallest unit its language has that holds a Dag and
   its tasks:

   | Language | One example is |
   |---|---|
   | Python | one `.py` file with one Dag; a directory only when it needs more files (basic #14's config) |
   | Go, Java | one package directory: the Dag, its tasks, its README |
   | TypeScript | one directory: the Dag module, its tasks, its README |

   Where Python has both a TaskFlow and a classic version, they are two files with the same task IDs, as
   measurement correction does (`example_<name>_decorator.py` and `example_<name>_operator.py`). In Go,
   TypeScript and Java there is one style, and all examples go into one examples bundle per language,
   separate from the e2e fixtures.
8. **Every example starts with the same header**, in the language's normal doc comment: the problem, the
   level, what to read first, what that already showed, and the new concept. A `# Concept 1:` comment
   (`// Concept 1:` in Go, TypeScript and Java) marks where the concept shows up in the code. The header is
   also the Dag's `doc_md`, so the UI shows it.
9. **READMEs are generated.** Each level gets a README listing its examples in reading order, with the
   languages that implement each, and a Mermaid diagram of which builds on which. Each example directory gets
   a README with its header and a diagram of its tasks. A prek hook and the smoke tests fail when they are out
   of date, so adding an example means writing the example and nothing else.
10. **The docs include the examples instead of copying them**, with `[START]`/`[END]` markers and
    `exampleinclude`, as the Python docs do today. `exampleinclude` takes a `:language:` option, so this works
    for the SDK guides too, and every snippet in the docs is code that runs.
11. **The review checklist's "a single feature or concept" becomes "a single new concept"**, so scenarios and
    storylines can combine features introduced earlier.

### How an example is tested

12. **Examples are not test fixtures.** Examples Refurbish already moves the test Dags out of the examples
    (#52475), so exact values and edge cases stay in test-only Dags. This ADR adds a test for each example: a
    unit test of its tasks, with a fake client where the language needs one, and an end-to-end smoke test that
    checks the outcome: the run succeeds, the expected branch ran, the Dag and its tasks have `doc_md`.
    Neither checks log text or exact values, so an example can be improved without rewriting its test. For
    Python, the smoke tests extend the existing `test_example_dags.py` and `test_example_dags_system.py`.

    In TypeScript, the unit tests wait for the public testing API (#77618) instead of copying today's
    workaround. `airflow dags test` can't run TypeScript Dags yet either (that is the other half of #77618), so
    until it can, the TypeScript smoke test triggers a real run, as the e2e tests do.

    Every example meets the plan's "Technical Excellence" rules. Beyond those, examples use only public API,
    Python examples pass ruff's `AIR` rules, and every example runs on a fresh clone with no external
    services: its data is generated and its "warehouse" is a SQLite file.

### How the language SDKs follow

13. **One list for every language.** An SDK implements an entry once its `capabilities.yaml` supports what the
    entry needs. If only something on the Dag is missing, such as an asset schedule, the Dag can be written in
    Python with `@task.stub` tasks in the language. An SDK may also add entries of its own after the shared
    list.

    | Same in every language | Each language decides |
    |---|---|
    | entry number and problem | file and directory layout (decision 7) |
    | task IDs | how the header becomes `doc_md` |
    | header fields and their order | how the example is built and packaged |
    | what the smoke test checks | how the entry name is spelled in packages |
    | Dag ID: `example_<name>` (Python adds `_decorator` or `_operator`), or `<language>_example_<name>` outside Python | |

### How the examples stay current

14. **Examples change in the same release as the feature.** When a feature changes, or an SDK gains one an
    entry needs, the examples that use it are updated or added in the same release, not left for later.

## Example

The daily park report storyline and the examples it builds on:

```mermaid
graph LR
  subgraph Basics
    ingest[readings ingest] --> retry[readings retry]
    quarantine[reading quarantine]
    production[daily production]
    stored[readings stored] --> landed[readings landed]
    city[city reports]
    signoff[monthly report sign-off]
  end
  subgraph Scenarios
    pipeline[readings pipeline]
    reporting[city reporting]
  end
  retry --> pipeline
  quarantine --> pipeline
  production --> pipeline
  stored --> pipeline
  landed --> reporting
  city --> reporting
  pipeline --> reporting
  reporting --> park[daily park report]
  signoff --> park
```

A basic adds one concept and marks it:

```python
"""
Fetch the turbine readings every night.

Level: basics
Read first: example_measurement_correction
Already shown there: tasks that run in order; passing a result to the next task.
New concept:
  1. Running on a schedule
"""


# [START example_readings_ingest]
@dag(schedule="@daily", doc_md=__doc__)  # Concept 1: a schedule
def example_readings_ingest():
    @task
    def fetch_readings() -> list[dict]: ...

    @task
    def save_readings(readings: list[dict]) -> None: ...

    save_readings(fetch_readings())


# [END example_readings_ingest]
```

A scenario adds none, so its header says what it combines:

```python
"""
Every hour, fetch the readings, set the bad ones aside, store the good ones, update the daily summary, and
mark the readings updated.

Level: scenarios
Read first: example_readings_retry, example_reading_quarantine, example_daily_production,
  example_readings_stored
Combines: schedules and retries; a quarantine for bad readings; raw and summary layers; updating an asset.
"""

READINGS = Asset("tailwind_readings")


@dag(schedule="@hourly", doc_md=__doc__)
def example_readings_pipeline():
    @task(retries=3, retry_delay=timedelta(minutes=1))
    def fetch_readings() -> list[dict]: ...

    @task
    def split_readings(readings: list[dict]) -> dict[str, list[dict]]: ...

    @task
    def quarantine_bad(readings: list[dict]) -> None: ...

    @task
    def store_good(readings: list[dict]) -> None: ...

    @task(outlets=[READINGS])
    def build_summary() -> None: ...

    split = split_readings(fetch_readings())
    quarantine_bad(split["bad"])
    store_good(split["good"]) >> build_summary()
```

The same basic in Go keeps the task IDs and puts the header in the package doc:

```go
// Package readingsingest fetches the turbine readings every night.
//
// Level: basics
// Read first: go_example_measurement_correction
// Already shown there: tasks that run in order; passing a result to the next task.
// New concept:
//  1. Running on a schedule
package readingsingest

func Dag() *airflow.DagRef {
    dag := airflow.Dag("go_example_readings_ingest", airflow.DagSpec{
        Schedule: "@daily", // Concept 1: a schedule
        DocMD:    docMD,    // generated from the package doc
        Tags:     []string{"example", "go", "schedule"},
    })
    readings := dag.Task(fetchReadings, airflow.TaskSpec{TaskID: "fetch_readings"})
    dag.Task(saveReadings, airflow.TaskSpec{TaskID: "save_readings"}, airflow.Inputs(readings))
    return dag
}
```

## Rollout

Small steps, each useful on its own:

1. Split the examples from the e2e fixtures, Go first (#77731), then TypeScript. The current examples move
   unchanged, so the tests keep passing.
2. Add the header format, the README generator and its prek hook, and the smoke tests, with the first three
   Python basics. Rename the measurement correction Dags to entry #1 and update the review checklist.
3. Add the rest of the basics, then the scenarios, then the storylines, and rescope #52478–#52483 to match.
   Each existing example file is removed, moved or kept as Examples Refurbish's table says.
4. The language SDKs add entries as their features allow.

## Consequences

- A new user starts from a problem they have and picks up the features along the way, in their language.
- Every example brings a unit test and a smoke test; READMEs and diagrams are generated and checked.
- The existing examples go where Examples Refurbish's table says, and the docs that include them are updated.
- Provider-specific examples stay in their provider and are not on the list. Since Airflow 3.3 each
  installed provider's `example_dags` is loaded as its own bundle when `load_examples` is on (#66161).
- Each language SDK keeps its own copy of the examples, in line with the list, and its e2e tests move to
  test-only Dags.

## Alternatives considered

- **Keep one example per feature.** Smallest change, but you still can't find an example without knowing the
  feature.
- **A gallery of unrelated use cases.** Each reads fine alone, but every one explains a new setting and
  nothing connects them.
- **Examples with no story** (`fetch_records`, `transform`). Short, but the reader can't tell why a step is
  there, and scenarios have nothing to tie them together.
- **A separate list per language.** Each SDK could pick what suits it, but the languages would drift and you
  couldn't compare the same example across them.

## Open questions

1. Where do the Python examples live? We lean towards `tailwind/{basics,scenarios,storylines}/` under the
   standard provider's `example_dags`, where measurement correction landed (#66257), so `airflow-core`
   doesn't grow. But Examples Refurbish's clean-up may mean `airflow-core`'s `example_dags`.
2. Are the existing example Dag tests enough for scenarios and storylines, which chain Dags through assets, or
   do they need their own CI job?
3. Who looks after the list, and what happens when an SDK can't support an entry yet? Some gaps today: SDK
   tasks can't update an asset, which three of the five scenarios need. Go has no public fake client for the
   unit tests. In TypeScript a mapped stub task gets no arguments (#71062), which blocks entry 6 and the
   scenarios built on it.
4. Is SQLite through the standard library the right "warehouse"? It avoids extra providers, but skips
   Connections and hooks, which real Dags use.

## Appendix A: the starting list

Every entry runs without external services.

### Basics

The last column links an entry to a use case or issue from Examples Refurbish, where there is one.

| # | Problem | New concept | Tailwind example | Examples Refurbish |
|---|---|---|---|---|
| 1 | clean one record and store it | tasks in order, passing results | measurement correction (merged) | #52482, #66257 |
| 2 | fetch new records every night | schedules | readings ingest | |
| 3 | try again when the source times out | retries | readings retry | |
| 4 | set bad records aside instead of failing the batch | a quarantine (dead letter queue) | reading quarantine | |
| 5 | load raw records and build a daily summary with SQL | raw and summary layers | daily production | |
| 6 | build one report per group, however many there are | fan out and fan in | city reports | #52483 |
| 7 | tell other Dags the data changed | updating an asset | readings stored | |
| 8 | start as soon as new records are stored | running when data changes | readings landed | |
| 9 | decide by severity, then by source, whether to publish, warn or hold | nested branches that join again | quality gate | |
| 10 | recompute past periods after a fix | each run owns one period | recalibration backfill | |
| 11 | pick a submitted job up again after a retry, instead of submitting it twice | state across retries (`task_state_store`) | yearly statistics job | |
| 12 | wait for a long job without holding a worker | deferring | yearly statistics wait | |
| 13 | open a connection to a remote site and always close it, even when a task fails | setup and teardown | turbine monitoring | #52480 |
| 14 | one report Dag per partner, listed in a config | Dags generated from config | shareholder reports | #52478 |
| 15 | have a manager approve a report before it's sent | waiting for a person | monthly report sign-off | |
| 16 | let whoever starts a run choose how it behaves | run conf and params | measurement notify | |
| 17 | keep a big Dag readable | task groups | park report sections | |
| 18 | start another team's Dag and wait for it | triggering a Dag run | maintenance job | |
| 19 | keep settings and credentials out of the code | Variables and Connections | turbine settings | |
| 20 | run only in the planned maintenance windows | a custom timetable | maintenance timetable | #52479 |
| 21 | when several reports fail and retry, rerun the important ones first | a custom weight rule | nightly reporting | the nightly use case (no issue yet) |
| 22 | start when a new data file is dropped, without a sensor waiting for it | watching for an outside event (`AssetWatcher`) | turbine report | #52481 |

### Scenarios

| Team | Story | Combines | Tailwind example |
|---|---|---|---|
| Data | fetch hourly, quarantine bad records, load the rest, update the summary, mark the data updated | 2, 3, 4, 5, 7 | readings pipeline |
| Operations | when the data changes, build and publish a report per group | 6, 7, 8 | city reporting |
| Data science | retrain a forecast weekly on a machine started just for it; deploy only if it beats the live one | 2, 9, 11, 13 | power forecast |
| AI | index documents for a chat tool; keep the live index if the new one looks incomplete | 6, 9 | equipment manual search |
| Quality | flag unusual readings and have a technician decide what to do with them | 7, 8, 15 | anomaly review |

### Storylines

| Team | Story | Combines | Tailwind example |
|---|---|---|---|
| Management | build the daily company report from the published reports; send it once approved | data pipeline, reporting, 15 | daily park report |
| Operations | once the data and the forecast are both updated, hold big differences for review; adds waiting for several assets | data pipeline, forecast, 15 | daily production review |

## Appendix B: what is not an example

| Not an example | Why not | Its batch part |
|---|---|---|
| shut down a turbine when an alarm fires | control, not data processing | a daily report of the alarms (6) |
| page the on-call technician for each alarm | someone is waiting; a Dag run per alarm is slow | a daily list of unacknowledged alarms (2, 6) |
| update a turbine's status on every report | one event at a time | flag turbines that stopped reporting today (2, 9) |
