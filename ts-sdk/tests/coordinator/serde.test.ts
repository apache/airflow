/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { describe, expect, it } from "vitest";

import {
  computeRelativeFileloc,
  serializeDag,
  serializeDagForSupervisor,
  serializeValue,
  unwrapTypeEncoding,
} from "../../src/coordinator/serde.js";
import { SERIALIZATION_VERSION } from "../../src/generated/dag-schema-fields.js";
import {
  Dag,
  Label,
  type DagSpec,
  type TaskGroupRef,
  type TaskRef,
  type TaskSpec,
} from "../../src/sdk/dag.js";
import { untyped } from "../helpers/casts.js";

type Json = Record<string, unknown>;
type WiredArgs = Record<string, TaskRef>;

interface StagingRefs {
  readonly extracted: TaskRef;
  readonly staging: TaskGroupRef;
  readonly reported: TaskRef;
}

/** Declare a task and place it, optionally behind some upstreams. */
function place(
  scope: Dag | TaskGroupRef,
  taskId: string,
  upstream: readonly TaskRef[] = [],
  spec?: TaskSpec,
) {
  const factory = async (_args: WiredArgs) => undefined;
  const inputs: Record<string, TaskRef> = {};
  upstream.forEach((ref, index) => {
    inputs[`in_${index}`] = ref;
  });
  return scope.task(taskId, factory, inputs, spec);
}

/** A one-task Dag, serialized. */
function serializeWith(spec: DagSpec, taskSpec?: TaskSpec): Json {
  const dag = new Dag("d", spec);
  place(dag, "t", [], taskSpec);
  return serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as Json;
}

function taskVar(serialized: Json, index = 0): Json {
  const tasks = serialized["tasks"] as { __type: string; __var: Json }[];
  expect(tasks[index]!.__type).toBe("operator");
  return tasks[index]!.__var;
}

/** Serialized tasks keyed by task id. */
function taskMap(serialized: Json): Map<string, Json> {
  const tasks = serialized["tasks"] as { __var: Json }[];
  return new Map(tasks.map(({ __var }) => [__var["task_id"] as string, __var]));
}

describe("serializeDag", () => {
  it("writes the fields Airflow always expects", () => {
    const serialized = serializeWith({});

    expect(serialized).toMatchObject({
      dag_id: "d",
      fileloc: "/bundles/app/bundle.mjs",
      relative_fileloc: "bundle.mjs",
      timezone: "UTC",
      dag_dependencies: [],
      edge_info: {},
      params: [],
      deadline: null,
      allowed_run_types: null,
    });
  });

  describe("a field Python reads from config when the Dag leaves it unset", () => {
    const keys = [
      "max_active_tasks",
      "max_active_runs",
      "max_consecutive_failed_dag_runs",
      "catchup",
      "disable_bundle_versioning",
    ];

    it("is left out, for Airflow to fill in from its own config", () => {
      const serialized = serializeWith({});

      expect(keys.filter((key) => key in serialized)).toEqual([]);
    });

    it("is written when the Dag sets it, even to the stock default", () => {
      const serialized = serializeWith({
        maxActiveTasks: 16,
        maxActiveRuns: 16,
        maxConsecutiveFailedDagRuns: 0,
        catchup: false,
        disableBundleVersioning: false,
      });

      expect(serialized).toMatchObject({
        max_active_tasks: 16,
        max_active_runs: 16,
        max_consecutive_failed_dag_runs: 0,
        catchup: false,
        disable_bundle_versioning: false,
      });
    });
  });

  it("puts every task in the flat root group", () => {
    const dag = new Dag("d");
    const first = place(dag, "first");
    place(dag, "second", [first]);

    expect(serializeDag(dag, "", ".")["task_group"]).toEqual({
      _group_id: null,
      group_display_name: "",
      prefix_group_id: true,
      tooltip: "",
      ui_color: "CornflowerBlue",
      ui_fgcolor: "#000",
      children: { first: ["operator", "first"], second: ["operator", "second"] },
      upstream_group_ids: [],
      downstream_group_ids: [],
      upstream_task_ids: [],
      downstream_task_ids: [],
    });
  });

  it("identifies a task as TypeScript rather than as a Python operator", () => {
    expect(taskVar(serializeWith({}))).toEqual({
      task_id: "t",
      task_type: "TypeScriptOperator",
      _task_module: "airflow.sdk.coordinators.node",
      language: "typescript",
      template_fields: [],
      is_stub: true,
      _needs_expansion: false,
    });
  });

  describe("queue", () => {
    it("gives every task the Dag's queue, which is what routes them here", () => {
      const dag = new Dag("d", { queue: "typescript" });
      place(dag, "one");
      place(dag, "two");

      const tasks = taskMap(serializeDag(dag, "", ".") as Json);
      expect([...tasks.values()].map((task) => task["queue"])).toEqual([
        "typescript",
        "typescript",
      ]);
    });

    it("lets a task name its own queue instead", () => {
      const dag = new Dag("d", { queue: "typescript" });
      place(dag, "light");
      place(dag, "heavy", [], { queue: "typescript_large" });

      const tasks = taskMap(serializeDag(dag, "", ".") as Json);
      expect(tasks.get("light")?.["queue"]).toBe("typescript");
      expect(tasks.get("heavy")?.["queue"]).toBe("typescript_large");
    });

    it("inherits the Dag's queue when a task passes an undefined queue", () => {
      const dag = new Dag("d", { queue: "typescript" });
      place(dag, "one", [], { queue: undefined });

      const tasks = taskMap(serializeDag(dag, "", ".") as Json);
      expect(tasks.get("one")?.["queue"]).toBe("typescript");
    });

    it("writes no queue when neither the Dag nor the task names one", () => {
      expect(taskVar(serializeWith({}))).not.toHaveProperty("queue");
    });

    it("preserves a Dag queue that equals the schema default", () => {
      const dag = new Dag("d", { queue: "default" });
      place(dag, "one");

      expect(taskMap(serializeDag(dag, "", ".") as Json).get("one")).toHaveProperty(
        "queue",
        "default",
      );
    });

    it("is not written onto the Dag itself, which has no queue field", () => {
      expect(serializeWith({ queue: "typescript" })).not.toHaveProperty("queue");
    });
  });

  describe("arg bindings", () => {
    it("binds an upstream reference as the xcom the API server resolves", () => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      const transform = async (_: { extracted: unknown }) => undefined;
      dag.task("transform", transform, { extracted });

      expect(taskMap(serializeDag(dag, "", ".") as Json).get("transform")).toMatchObject({
        is_stub: true,
        _arg_bindings: [{ name: "extracted", kind: "xcom", task_id: "extract" }],
      });
    });

    it("binds a literal as plain JSON, as Python writes it", () => {
      const dag = new Dag("d");
      const transform = async (_: {
        regionCode: string;
        limits: number[];
        options: { retry: { count: number } };
        rows: { n: number }[];
        cursor: string | null;
      }) => undefined;
      dag.task("transform", transform, {
        regionCode: "us",
        limits: [1, 2],
        options: { retry: { count: 2 } },
        rows: [{ n: 1 }],
        cursor: null,
      });

      expect(
        taskMap(serializeDag(dag, "", ".") as Json).get("transform")!["_arg_bindings"],
      ).toEqual([
        { name: "regionCode", kind: "literal", value: "us" },
        { name: "limits", kind: "literal", value: [1, 2] },
        { name: "options", kind: "literal", value: { retry: { count: 2 } } },
        { name: "rows", kind: "literal", value: [{ n: 1 }] },
        { name: "cursor", kind: "literal", value: null },
      ]);
    });

    it.each([
      ["a Date", new Date(0)],
      ["a Map", new Map([["a", 1]])],
      ["a Set", new Set([1])],
      ["a Point", new (class Point {})()],
      ["an Int8Array", new Int8Array(1)],
      ["Infinity", Number.POSITIVE_INFINITY],
    ])("rejects a literal holding %s, which JSON cannot carry", (description, value) => {
      const dag = new Dag("d");
      const transform = async (_: { options: unknown }) => undefined;
      // @ts-expect-error exercising the runtime guard against an untyped caller.
      dag.task("transform", transform, { options: { items: [value] } });

      expect(() => serializeDag(dag, "", ".")).toThrowError(
        `Input "options" of task "transform" of Dag "d" holds ${description} at items[0], which JSON cannot carry`,
      );
    });

    it("keeps the order the call named the arguments in", () => {
      const dag = new Dag("d");
      const north = place(dag, "north");
      const south = place(dag, "south");
      const summarize = async (_: { south: unknown; north: unknown; label: string }) => undefined;
      dag.task("summarize", summarize, { south, north, label: "both" });

      const bindings = taskMap(serializeDag(dag, "", ".") as Json).get("summarize")![
        "_arg_bindings"
      ] as { name: string }[];
      expect(bindings.map(({ name }) => name)).toEqual(["south", "north", "label"]);
    });

    it("leaves the key out for a task called with no arguments", () => {
      expect(taskVar(serializeWith({}))).not.toHaveProperty("_arg_bindings");
    });
  });

  describe("timetable", () => {
    it.each([
      ["unset", undefined, { __type: "airflow.timetables.simple.NullTimetable", __var: {} }],
      ["@once", "@once", { __type: "airflow.timetables.simple.OnceTimetable", __var: {} }],
      [
        "@continuous",
        "@continuous",
        { __type: "airflow.timetables.simple.ContinuousTimetable", __var: {} },
      ],
      [
        "a cron expression",
        "0 3 * * *",
        {
          __type: "airflow.timetables.trigger.CronTriggerTimetable",
          __var: {
            expression: "0 3 * * *",
            timezone: "UTC",
            interval: 0,
            run_immediately: false,
          },
        },
      ],
    ])("maps %s onto the matching timetable", (_name, schedule, expected) => {
      expect(serializeWith({ schedule })["timetable"]).toEqual(expected);
    });

    it.each([
      ["@hourly", "0 * * * *"],
      ["@daily", "0 0 * * *"],
      ["@weekly", "0 0 * * 0"],
      ["@monthly", "0 0 1 * *"],
      ["@quarterly", "0 0 1 */3 *"],
      ["@yearly", "0 0 1 1 *"],
    ])("expands the preset %s the way Python records it", (schedule, expression) => {
      // Both spellings rebuild the same timetable, but the expression is what
      // the Dag's summary and its hash are taken from, so writing the preset
      // verbatim would disagree with the same Dag written in Python.
      const timetable = serializeWith({ schedule })["timetable"] as Json;
      expect(timetable["__type"]).toBe("airflow.timetables.trigger.CronTriggerTimetable");
      expect((timetable["__var"] as Json)["expression"]).toBe(expression);
    });

    it.each(["@midnight", "@annually", "@Daily", "@MIDNIGHT"])(
      "keeps the croniter alias %s unexpanded, as Python stores it",
      (schedule) => {
        const timetable = serializeWith({ schedule })["timetable"] as Json;
        expect(timetable["__type"]).toBe("airflow.timetables.trigger.CronTriggerTimetable");
        expect((timetable["__var"] as Json)["expression"]).toBe(schedule);
      },
    );

    it.each([
      ["prose", "every tuesday"],
      ["too few fields", "0 0 * *"],
      ["too many fields", "0 0 * * * * *"],
      ["an empty list item", "0 0 * * 1,"],
      ["an unknown preset", "@fortnightly"],
    ])("rejects %s rather than writing a schedule nothing can parse", (_label, schedule) => {
      expect(() => serializeWith({ schedule })).toThrowError(
        /is not a cron expression or a preset/,
      );
    });

    it.each([
      ["a six-field expression", "0 0 0 * * *"],
      ["named weekdays", "0 0 * * MON-FRI"],
      ["a list of named weekdays", "0 9 * * MON,WED,FRI"],
      ["a list of named months", "0 0 1 JAN,JUL *"],
      ["the nth named weekday", "0 0 * * MON#2"],
      ["a step", "*/15 * * * *"],
      ["croniter's random value", "R 0 * * *"],
      ["a random value in a range", "R(0-29) 0 * * *"],
    ])("accepts %s", (_label, schedule) => {
      expect(() => serializeWith({ schedule })).not.toThrow();
    });

    it.each([
      ["an asset expression", { assets: ["s3://bucket/key"] }, /an object schedule names a Python/],
      ["a number", 86400, /a number schedule names a Python/],
      ["an empty string", "", /schedule for Dag "d" is empty/],
      ["a blank string", "   ", /schedule for Dag "d" is empty/],
    ])("rejects %s", (_name, schedule, expected) => {
      expect(() => serializeWith({ schedule } as DagSpec)).toThrowError(expected);
    });
  });

  describe("non-decorated fields", () => {
    it("writes them as bare values, without the type encoding", () => {
      const serialized = serializeWith({
        startDate: new Date("2026-01-01T00:00:00Z"),
        endDate: new Date("2026-12-31T23:30:15Z"),
        dagrunTimeout: 300,
        tags: ["gamma", "alpha"],
        description: "demo",
      });

      expect(serialized).toMatchObject({
        start_date: 1767225600,
        end_date: 1798759815,
        dagrun_timeout: 300,
        // Python holds tags in a set and writes them sorted.
        tags: ["alpha", "gamma"],
        description: "demo",
      });
    });

    it("keeps only what a decorated field would keep", () => {
      // The two halves of the split: everything above went through
      // serializeValue and then lost its wrapper, because no authoring field is
      // in Python's decorated set. A decorated field would stop at the first.
      const wrapped = serializeValue(new Date("2026-01-01T00:00:00Z"));
      expect(wrapped).toEqual({ __type: "datetime", __var: 1767225600 });
      expect(unwrapTypeEncoding(wrapped)).toBe(1767225600);
    });

    it("collapses duplicate tags, as the set Python holds them in does", () => {
      expect(serializeWith({ tags: ["b", "a", "b"] })["tags"]).toEqual(["a", "b"]);
    });
  });

  describe("schema defaults", () => {
    it("writes Dag fields explicitly set to their schema defaults", () => {
      const serialized = serializeWith({ failFast: false, renderTemplateAsNativeObj: false });
      expect(serialized).toHaveProperty("fail_fast", false);
      expect(serialized).toHaveProperty("render_template_as_native_obj", false);
    });

    it("leaves unset Dag fields out", () => {
      const serialized = serializeWith({});
      expect(serialized).not.toHaveProperty("fail_fast");
      expect(serialized).not.toHaveProperty("render_template_as_native_obj");
    });

    it("writes a Dag field that differs from its schema default", () => {
      expect(serializeWith({ failFast: true })).toMatchObject({ fail_fast: true });
    });

    it("writes task fields explicitly set to their schema defaults", () => {
      const task = taskVar(
        serializeWith(
          {},
          { retries: 0, queue: "default", pool: "default_pool", retryDelay: 300, owner: "airflow" },
        ),
      );
      expect(task).toMatchObject({
        retries: 0,
        queue: "default",
        pool: "default_pool",
        retry_delay: 300,
        owner: "airflow",
      });
    });

    it.each([undefined, false])(
      "writes depends_on_past for waitForDownstream, with dependsOnPast %s, as Python does",
      (dependsOnPast) => {
        const task = taskVar(
          serializeWith(
            {},
            { waitForDownstream: true, ...(dependsOnPast !== undefined && { dependsOnPast }) },
          ),
        );
        expect(task).toMatchObject({ wait_for_downstream: true, depends_on_past: true });
      },
    );

    it("refuses poolSlots below 1 when the task is declared, as Python does", () => {
      expect(() => serializeWith({}, { poolSlots: 0 })).toThrow(
        'poolSlots of Dag "d" task "t" cannot be less than 1, got 0',
      );
    });

    it("leaves task fields out when the author does not set them", () => {
      const task = taskVar(serializeWith({}));
      for (const key of ["retries", "queue", "pool", "retry_delay", "owner"]) {
        expect(task).not.toHaveProperty(key);
      }
    });

    it("writes task fields that differ from their schema defaults", () => {
      const task = taskVar(
        serializeWith(
          {},
          {
            retries: 2,
            queue: "typescript",
            retryDelay: 600,
            executionTimeout: 5,
            taskDisplayName: "Load rows",
          },
        ),
      );
      expect(task).toMatchObject({
        retries: 2,
        queue: "typescript",
        retry_delay: 600,
        execution_timeout: 5,
        _task_display_name: "Load rows",
      });
    });

    it("writes returns_dag_result only when the task sets it", () => {
      expect(taskVar(serializeWith({}, {}))).not.toHaveProperty("returns_dag_result");
      for (const value of [true, false]) {
        expect(taskVar(serializeWith({}, { returnsDagResult: value }))).toMatchObject({
          returns_dag_result: value,
        });
      }
    });

    it("never writes the email flags, which have no recipient to reach", () => {
      const task = taskVar(serializeWith({}, { emailOnFailure: false, emailOnRetry: false }));
      expect(task).not.toHaveProperty("email_on_failure");
      expect(task).not.toHaveProperty("email_on_retry");
    });
  });

  describe("downstream_task_ids", () => {
    it("inverts the recorded wiring, sorted", () => {
      const dag = new Dag("d");
      const root = place(dag, "root");
      const right = place(dag, "right", [root]);
      const left = place(dag, "left", [root]);
      place(dag, "join", [right, left]);

      const serialized = serializeDag(dag, "", ".") as Json;
      expect(taskVar(serialized, 0)["downstream_task_ids"]).toEqual(["left", "right"]);
      expect(taskVar(serialized, 1)["downstream_task_ids"]).toEqual(["join"]);
      expect(taskVar(serialized, 3)).not.toHaveProperty("downstream_task_ids");
    });

    it("counts one edge when two arguments come from the same upstream", () => {
      const dag = new Dag("d");
      const upstream = place(dag, "up");
      place(dag, "down", [upstream, upstream]);

      expect(taskVar(serializeDag(dag, "", ".") as Json, 0)["downstream_task_ids"]).toEqual([
        "down",
      ]);
    });

    it("ignores a literal argument that looks like a reference", () => {
      const dag = new Dag("d");
      place(dag, "up");
      const factory = async (_args: WiredArgs) => undefined;
      dag.task("down", factory, { config: untyped<TaskRef>({ dagId: "d", taskId: "up" }) });

      expect(taskVar(serializeDag(dag, "", ".") as Json, 0)).not.toHaveProperty(
        "downstream_task_ids",
      );
    });
  });

  describe("order-only edges", () => {
    it("writes an edge between two tasks onto the upstream task", () => {
      const dag = new Dag("d");
      const loaded = place(dag, "load");
      const cleaned = place(dag, "cleanup");
      loaded.before(cleaned);

      expect(taskVar(serializeDag(dag, "", ".") as Json, 0)["downstream_task_ids"]).toEqual([
        "cleanup",
      ]);
    });

    it("joins the wiring on one graph, since the serialized Dag has only one", () => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      place(dag, "transform", [extracted]);
      const cleaned = place(dag, "cleanup");
      extracted.before(cleaned);

      expect(taskVar(serializeDag(dag, "", ".") as Json, 0)["downstream_task_ids"]).toEqual([
        "cleanup",
        "transform",
      ]);
    });

    it("writes edge labels keyed by the group join nodes at a group end", () => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      const transformed = place(dag, "transform", [extracted]);
      const staging = dag.taskGroup("staging");
      place(staging, "stage");
      const loaded = place(dag, "load");
      extracted.before(Label.of("rows").on(transformed));
      transformed.before(Label.of("staged").on(staging));
      staging.before(Label.of("ready").on(loaded));

      expect((serializeDag(dag, "", ".") as Json)["edge_info"]).toEqual({
        extract: { transform: { label: "rows" } },
        transform: {
          "staging.upstream_join_id": { label: "staged" },
          "staging.stage": { label: "staged" },
        },
        "staging.downstream_join_id": { load: { label: "ready" } },
      });
    });

    it.each([
      [
        "a task's before() labels the edges to the group's roots",
        (refs: StagingRefs) => refs.extracted.before(Label.of("L").on(refs.staging)),
        {
          extract: {
            "staging.upstream_join_id": { label: "L" },
            "staging.stage": { label: "L" },
            "staging.audit": { label: "L" },
          },
        },
      ],
      [
        "a task's after() labels the edges from the group's leaves",
        (refs: StagingRefs) => refs.reported.after(Label.of("L").on(refs.staging)),
        {
          "staging.downstream_join_id": { report: { label: "L" } },
          "staging.check": { report: { label: "L" } },
          "staging.audit": { report: { label: "L" } },
        },
      ],
      [
        "a group's after() labels only the edge to its join node",
        (refs: StagingRefs) => refs.staging.after(Label.of("L").on(refs.extracted)),
        { extract: { "staging.upstream_join_id": { label: "L" } } },
      ],
      [
        "a group's before() labels only the edge from its join node",
        (refs: StagingRefs) => refs.staging.before(Label.of("L").on(refs.reported)),
        { "staging.downstream_join_id": { report: { label: "L" } } },
      ],
    ])("%s", (_name, draw, expected) => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      const staging = dag.taskGroup("staging");
      const staged = place(staging, "stage");
      place(staging, "check", [staged]);
      place(staging, "audit");
      const reported = place(dag, "report");
      draw({ extracted, staging, reported });

      expect((serializeDag(dag, "", ".") as Json)["edge_info"]).toEqual(expected);
    });

    it("keeps the root labels of before() when the group's after() relabels the edge", () => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      const staging = dag.taskGroup("staging");
      place(staging, "stage");
      extracted.before(Label.of("first").on(staging));
      staging.after(Label.of("second").on(extracted));

      expect((serializeDag(dag, "", ".") as Json)["edge_info"]).toEqual({
        extract: {
          "staging.stage": { label: "first" },
          "staging.upstream_join_id": { label: "second" },
        },
      });
    });

    it("labels no task edge of a group edge from a task in a group, or past an empty group", () => {
      const dag = new Dag("d");
      const transform = dag.taskGroup("transform");
      const cleaned = place(transform, "clean");
      const nulls = place(transform.taskGroup("checks"), "nulls");
      const publish = dag.taskGroup("publish");
      place(publish, "push");
      const extracted = place(dag, "extract");
      const empty = dag.taskGroup("empty");
      const loaded = place(dag, "load");
      const reported = place(dag, "report");
      cleaned.before(Label.of("rows").on(publish));
      nulls.before(Label.of("checked").on(publish));
      nulls.after(Label.of("pushed").on(publish));
      extracted.before(Label.of("to empty").on(empty));
      empty.before(loaded);
      reported.after(Label.of("from empty").on(empty));

      expect((serializeDag(dag, "", ".") as Json)["edge_info"]).toEqual({
        "transform.clean": { "publish.upstream_join_id": { label: "rows" } },
        "transform.checks.nulls": { "publish.upstream_join_id": { label: "checked" } },
        "publish.downstream_join_id": { "transform.checks.nulls": { label: "pushed" } },
        extract: { "empty.upstream_join_id": { label: "to empty" } },
        "empty.downstream_join_id": { report: { label: "from empty" } },
      });
    });

    it("keeps labelling a root that a later edge inside the group puts behind another task", () => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      const g = dag.taskGroup("g");
      const first = g.taskGroup("first");
      place(first, "x");
      const second = g.taskGroup("second");
      place(second, "y");
      extracted.before(Label.of("rows").on(g));
      first.before(second);

      expect((serializeDag(dag, "", ".") as Json)["edge_info"]).toEqual({
        extract: {
          "g.upstream_join_id": { label: "rows" },
          "g.first.x": { label: "rows" },
          "g.second.y": { label: "rows" },
        },
      });
    });

    it("keeps labelling a leaf that a later edge inside the group puts before another task", () => {
      const dag = new Dag("d");
      const g = dag.taskGroup("g");
      const first = g.taskGroup("first");
      place(first, "x");
      const second = g.taskGroup("second");
      place(second, "y");
      const reported = place(dag, "report");
      reported.after(Label.of("rows").on(g));
      first.before(second);

      expect((serializeDag(dag, "", ".") as Json)["edge_info"]).toEqual({
        "g.downstream_join_id": { report: { label: "rows" } },
        "g.first.x": { report: { label: "rows" } },
        "g.second.y": { report: { label: "rows" } },
      });
    });

    it("labels no task that an earlier edge inside the group put behind another task", () => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      const outer = dag.taskGroup("outer");
      const t = place(outer, "t");
      const inner = outer.taskGroup("inner");
      place(inner, "i");
      inner.before(t);
      extracted.before(Label.of("rows").on(outer));

      expect((serializeDag(dag, "", ".") as Json)["edge_info"]).toEqual({
        extract: {
          "outer.upstream_join_id": { label: "rows" },
          "outer.inner.i": { label: "rows" },
        },
      });
    });

    it("gives a task edge the label set last, by the edge itself or by its group edge", () => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      const transform = dag.taskGroup("transform");
      const cleaned = place(transform, "clean");
      const validated = place(transform, "validate");
      extracted.before(Label.of("rows").on(cleaned), validated);
      extracted.before(Label.of("to transform").on(transform));
      // Drawing this edge again without a label does not set a new label.
      extracted.before(cleaned);

      expect((serializeDag(dag, "", ".") as Json)["edge_info"]).toEqual({
        extract: {
          "transform.clean": { label: "to transform" },
          "transform.validate": { label: "to transform" },
          "transform.upstream_join_id": { label: "to transform" },
        },
      });

      extracted.before(Label.of("rows").on(cleaned));

      expect((serializeDag(dag, "", ".") as Json)["edge_info"]).toEqual({
        extract: {
          "transform.clean": { label: "rows" },
          "transform.validate": { label: "to transform" },
          "transform.upstream_join_id": { label: "to transform" },
        },
      });
    });

    it("lets a later group edge relabel a task edge that an earlier one labelled", () => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      const outer = dag.taskGroup("outer");
      const inner = outer.taskGroup("inner");
      place(inner, "i");
      extracted.before(Label.of("a").on(outer));
      extracted.before(Label.of("b").on(inner));

      expect((serializeDag(dag, "", ".") as Json)["edge_info"]).toEqual({
        extract: {
          "outer.inner.i": { label: "b" },
          "outer.upstream_join_id": { label: "a" },
          "outer.inner.upstream_join_id": { label: "b" },
        },
      });

      extracted.before(Label.of("c").on(outer));

      expect((serializeDag(dag, "", ".") as Json)["edge_info"]).toEqual({
        extract: {
          "outer.inner.i": { label: "c" },
          "outer.upstream_join_id": { label: "c" },
          "outer.inner.upstream_join_id": { label: "b" },
        },
      });
    });

    it("counts one edge when the wiring already drew it", () => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      const transformed = place(dag, "transform", [extracted]);
      extracted.before(transformed);

      expect(taskVar(serializeDag(dag, "", ".") as Json, 0)["downstream_task_ids"]).toEqual([
        "transform",
      ]);
    });
  });

  describe("task_group", () => {
    /** The Dag's root task group, as the serialized payload carries it. */
    function rootGroup(dag: Dag): Json {
      return (serializeDag(dag, "", ".") as Json)["task_group"] as Json;
    }

    it("puts a Dag's top-level tasks in the root group", () => {
      const dag = new Dag("d");
      place(dag, "alpha");
      place(dag, "beta");

      expect(rootGroup(dag)).toMatchObject({
        _group_id: null,
        prefix_group_id: true,
        children: { alpha: ["operator", "alpha"], beta: ["operator", "beta"] },
      });
    });

    it("nests a group by embedding its own object, as Python does", () => {
      const dag = new Dag("d");
      place(dag, "top");
      const staging = dag.taskGroup("staging");
      place(staging, "stage");

      const root = rootGroup(dag);
      expect(root["children"]).toMatchObject({ top: ["operator", "top"] });
      const [kind, nested] = (root["children"] as Json)["staging"] as [string, Json];
      expect(kind).toBe("taskgroup");
      expect(nested).toMatchObject({
        _group_id: "staging",
        children: { "staging.stage": ["operator", "staging.stage"] },
      });
    });

    it("carries prefixGroupId off, with the ids it holds as written", () => {
      const dag = new Dag("d");
      place(dag.taskGroup("checks", { prefixGroupId: false }), "nulls");

      const [, checks] = (rootGroup(dag)["children"] as Json)["checks"] as [string, Json];
      expect(checks).toMatchObject({
        _group_id: "checks",
        prefix_group_id: false,
        children: { nulls: ["operator", "nulls"] },
      });
    });

    it("writes the options of a group as Python's TaskGroup does", () => {
      const dag = new Dag("d");
      const transform = dag.taskGroup("transform", {
        groupDisplayName: "Transform",
        tooltip: "cleans the rows",
        docMd: "# transform",
        uiColor: "#f0f0f0",
        uiFgColor: "#101010",
      });
      place(transform, "clean");
      place(transform.taskGroup("checks"), "nulls");

      const [, group] = (rootGroup(dag)["children"] as Json)["transform"] as [string, Json];
      expect(group).toMatchObject({
        _group_id: "transform",
        group_display_name: "Transform",
        prefix_group_id: true,
        tooltip: "cleans the rows",
        ui_color: "#f0f0f0",
        ui_fgcolor: "#101010",
        doc_md: "# transform",
      });
      // A group without options keeps Python's defaults, and no doc_md key at all.
      const [, checks] = (group["children"] as Json)["transform.checks"] as [string, Json];
      expect(checks).toMatchObject({
        group_display_name: "",
        tooltip: "",
        ui_color: "CornflowerBlue",
        ui_fgcolor: "#000",
      });
      expect(checks).not.toHaveProperty("doc_md");
    });

    it("keeps a grouped task out of the root group's children", () => {
      const dag = new Dag("d");
      place(dag.taskGroup("staging"), "stage");

      expect(Object.keys(rootGroup(dag)["children"] as Json)).toEqual(["staging"]);
    });

    it("nests to any depth", () => {
      const dag = new Dag("d");
      const outer = dag.taskGroup("outer");
      place(outer.taskGroup("inner"), "deep");

      const root = rootGroup(dag);
      const [, outerGroup] = (root["children"] as Json)["outer"] as [string, Json];
      const [, innerGroup] = (outerGroup["children"] as Json)["outer.inner"] as [string, Json];
      // The local segment, as Python records it: the qualified id is rebuilt
      // from where the group sits in the tree.
      expect(innerGroup).toMatchObject({
        _group_id: "inner",
        children: { "outer.inner.deep": ["operator", "outer.inner.deep"] },
      });
    });

    it("records an edge between a group and a task on the group", () => {
      const dag = new Dag("d");
      const staging = dag.taskGroup("staging");
      place(staging, "stage");
      const loaded = place(dag, "load");
      staging.before(loaded);

      const [, group] = (rootGroup(dag)["children"] as Json)["staging"] as [string, Json];
      expect(group).toMatchObject({
        downstream_task_ids: ["load"],
        upstream_task_ids: [],
        downstream_group_ids: [],
        upstream_group_ids: [],
      });
      // And expanded onto the task graph, which is the only one the scheduler
      // reads: the group's leaves carry the edge to the task it points at.
      expect(taskVar(serializeDag(dag, "", ".") as Json, 0)["downstream_task_ids"]).toEqual([
        "load",
      ]);
    });

    it("records an edge between two groups on both of them", () => {
      const dag = new Dag("d");
      const first = dag.taskGroup("first");
      place(first, "a");
      const second = dag.taskGroup("second");
      place(second, "b");
      first.before(second);

      const children = rootGroup(dag)["children"] as Json;
      const [, firstGroup] = children["first"] as [string, Json];
      const [, secondGroup] = children["second"] as [string, Json];
      expect(firstGroup).toMatchObject({
        downstream_group_ids: ["second"],
        upstream_group_ids: [],
      });
      expect(secondGroup).toMatchObject({
        upstream_group_ids: ["first"],
        downstream_group_ids: [],
      });
    });

    it("records an upstream task on the group it points at", () => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      const staging = dag.taskGroup("staging");
      place(staging, "stage");
      extracted.before(staging);

      const [, group] = (rootGroup(dag)["children"] as Json)["staging"] as [string, Json];
      expect(group).toMatchObject({ upstream_task_ids: ["extract"], downstream_task_ids: [] });
    });

    it("expands an edge into a group onto its roots, not every task it holds", () => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      const staging = dag.taskGroup("staging");
      const staged = place(staging, "stage");
      place(staging, "check", [staged]);
      extracted.before(staging);

      // "staging.check" already runs after "staging.stage", so the edge in
      // reaches only the task that starts the group.
      expect(taskVar(serializeDag(dag, "", ".") as Json, 0)["downstream_task_ids"]).toEqual([
        "staging.stage",
      ]);
    });

    it("expands an edge out of a group from its leaves", () => {
      const dag = new Dag("d");
      const staging = dag.taskGroup("staging");
      const staged = place(staging, "stage");
      place(staging, "check", [staged]);
      const loaded = place(dag, "load");
      staging.before(loaded);

      const serialized = serializeDag(dag, "", ".") as Json;
      // "staging.stage" keeps its own intra-group edge and nothing more: the
      // edge out of the group leaves from the task that finishes it.
      expect(taskVar(serialized, 0)["downstream_task_ids"]).toEqual(["staging.check"]);
      expect(taskVar(serialized, 1)["downstream_task_ids"]).toEqual(["load"]);
    });

    it("joins one group's leaves to the next group's roots", () => {
      const dag = new Dag("d");
      const first = dag.taskGroup("first");
      const firstHead = place(first, "head");
      place(first, "tail", [firstHead]);
      const second = dag.taskGroup("second");
      const secondHead = place(second, "head");
      place(second, "tail", [secondHead]);
      first.before(second);

      const serialized = serializeDag(dag, "", ".") as Json;
      expect(taskVar(serialized, 1)["downstream_task_ids"]).toEqual(["second.head"]);
      const children = rootGroup(dag)["children"] as Json;
      const [, secondGroup] = children["second"] as [string, Json];
      // The downstream group records the upstream's leaves as well as the
      // group itself; the upstream group records only the group edge.
      expect(secondGroup).toMatchObject({
        upstream_group_ids: ["first"],
        upstream_task_ids: ["first.tail"],
      });
      const [, firstGroup] = children["first"] as [string, Json];
      expect(firstGroup).toMatchObject({
        downstream_group_ids: ["second"],
        downstream_task_ids: [],
      });
    });

    it("reaches a task held by a nested group", () => {
      const dag = new Dag("d");
      const extracted = place(dag, "extract");
      const outer = dag.taskGroup("outer");
      place(outer.taskGroup("inner"), "deep");
      extracted.before(outer);

      expect(taskVar(serializeDag(dag, "", ".") as Json, 0)["downstream_task_ids"]).toEqual([
        "outer.inner.deep",
      ]);
    });

    it("carries an empty group, which holds nothing and constrains nothing", () => {
      const dag = new Dag("d");
      place(dag, "solo");
      dag.taskGroup("empty");

      const [, group] = (rootGroup(dag)["children"] as Json)["empty"] as [string, Json];
      expect(group).toMatchObject({ _group_id: "empty", children: {} });
    });

    it("steps over an empty group so a chain through it still orders its ends", () => {
      // An empty group has no roots and no leaves, so the two edges used to
      // expand into nothing at all and `after` ran beside `before`. Python
      // bridges the gap by walking up through the group's own upstreams.
      const dag = new Dag("d");
      const before = place(dag, "before");
      const after = place(dag, "after");
      const empty = dag.taskGroup("empty");
      before.before(empty);
      empty.before(after);

      const tasks = taskMap(serializeDag(dag, "", ".") as Json);
      expect(tasks.get("before")?.["downstream_task_ids"]).toEqual(["after"]);
    });

    it("steps over a chain of empty groups", () => {
      const dag = new Dag("d");
      const before = place(dag, "before");
      const after = place(dag, "after");
      const first = dag.taskGroup("first");
      const second = dag.taskGroup("second");
      before.before(first);
      first.before(second);
      second.before(after);

      const tasks = taskMap(serializeDag(dag, "", ".") as Json);
      expect(tasks.get("before")?.["downstream_task_ids"]).toEqual(["after"]);
    });

    it("steps over an empty nested group to the tasks of the group holding it", () => {
      // Python's find_leaves falls back to the parent group, so an edge out of
      // an empty nested group leaves from whatever the parent finishes with.
      const dag = new Dag("d");
      const outer = dag.taskGroup("outer");
      place(outer, "t");
      const inner = outer.taskGroup("inner");
      const load = place(dag, "load");
      inner.before(load);

      const tasks = taskMap(serializeDag(dag, "", ".") as Json);
      expect(tasks.get("outer.t")?.["downstream_task_ids"]).toEqual(["load"]);
    });

    it("steps over a chain of empty nested groups to the group holding them", () => {
      // The fallback is a walk, not one step: mid holds only inner, so neither
      // has leaves and the edge leaves from outer's.
      const dag = new Dag("d");
      const outer = dag.taskGroup("outer");
      place(outer, "t");
      const inner = outer.taskGroup("mid").taskGroup("inner");
      const load = place(dag, "load");
      inner.before(load);

      const tasks = taskMap(serializeDag(dag, "", ".") as Json);
      expect(tasks.get("outer.t")?.["downstream_task_ids"]).toEqual(["load"]);
    });

    it("draws nothing into an empty nested group, which has no roots to reach", () => {
      // Only the upstream side falls back to the parent. Python resolves a
      // group standing downstream through get_roots() alone, with no such
      // walk, so an edge in reaches nothing rather than the parent's tasks.
      const dag = new Dag("d");
      const outer = dag.taskGroup("outer");
      place(outer, "t");
      const inner = outer.taskGroup("inner");
      place(dag, "extract").before(inner);

      const tasks = taskMap(serializeDag(dag, "", ".") as Json);
      expect(tasks.get("extract")).not.toHaveProperty("downstream_task_ids");
    });

    it("draws nothing when an empty group has no other side to reach", () => {
      const dag = new Dag("d");
      const before = place(dag, "before");
      before.before(dag.taskGroup("empty"));

      const tasks = taskMap(serializeDag(dag, "", ".") as Json);
      expect(tasks.get("before")).not.toHaveProperty("downstream_task_ids");
    });
  });

  describe("rejects a value the schema cannot carry", () => {
    it.each([
      ["startDate", { startDate: "2026-01-01" }, /startDate for Dag "d" must be a valid Date/],
      ["an invalid Date", { startDate: new Date("nope") }, /must be a valid Date/],
      ["description", { description: 7 }, /description for Dag "d" must be a string/],
      ["catchup", { catchup: "yes" }, /catchup for Dag "d" must be a boolean/],
      [
        "maxActiveRuns",
        { maxActiveRuns: "3" },
        /maxActiveRuns for Dag "d" must be a finite number/,
      ],
      ["dagrunTimeout", { dagrunTimeout: Infinity }, /must be a duration in seconds/],
      ["tags", { tags: ["a", 2] }, /tags for Dag "d" must be an array of strings/],
    ])("on %s", (_name, spec, expected) => {
      expect(() => serializeWith(spec as DagSpec)).toThrowError(expected);
    });

    it("names the task a bad task field belongs to", () => {
      // @ts-expect-error exercising the runtime guard against an untyped caller.
      expect(() => serializeWith({}, { retries: "two" })).toThrowError(
        /retries for task "t" of Dag "d" must be a finite number/,
      );
    });
  });
});

describe("serializeDagForSupervisor", () => {
  it("writes the Dag document as the Dag processor receives it, located by the relative path", () => {
    const dag = new Dag("d");
    const files = dag.task("files", async (): Promise<string[]> => ["a"]);
    dag
      .task("measure", async (_args: { path: string }) => 1)
      .expand({ path: files.map((path) => path.trim()) });

    const document = serializeDagForSupervisor(dag, "dags/bundle.mjs") as Json;
    const sent = document["dag"] as Json;

    expect(document["__version"]).toBe(SERIALIZATION_VERSION);
    expect(sent).toEqual(serializeDag(dag, "dags/bundle.mjs", "dags/bundle.mjs"));
    expect(sent["fileloc"]).toBe("dags/bundle.mjs");
    expect([...taskMap(sent).keys()]).toEqual(["files", "measure"]);
    expect(Object.keys((sent["task_group"] as { children: Json }).children)).toEqual([
      "files",
      "measure",
    ]);
  });
});

describe("serializeValue", () => {
  it.each([
    ["a string", "x", "x"],
    ["a boolean", true, true],
    ["a number", 1.5, 1.5],
    ["null", null, null],
    ["undefined", undefined, null],
    ["a list, without a wrapper", [1, "a"], [1, "a"]],
  ])("passes %s through", (_name, value, expected) => {
    expect(serializeValue(value)).toEqual(expected);
  });

  it("encodes a Date as fractional epoch seconds", () => {
    expect(serializeValue(new Date("2026-01-01T00:00:00.500Z"))).toEqual({
      __type: "datetime",
      __var: 1767225600.5,
    });
  });

  it("encodes a Set as a sorted list", () => {
    expect(serializeValue(new Set(["gamma", "alpha", "beta"]))).toEqual({
      __type: "set",
      __var: ["alpha", "beta", "gamma"],
    });
  });

  it.each([
    ["an object", { b: 1, a: "x" }],
    [
      "a Map",
      new Map<string, unknown>([
        ["b", 1],
        ["a", "x"],
      ]),
    ],
  ])("encodes %s as a dict", (_name, value) => {
    expect(serializeValue(value)).toEqual({ __type: "dict", __var: { b: 1, a: "x" } });
  });

  it("recurses into nested values", () => {
    expect(serializeValue({ when: new Date("2026-01-01T00:00:00Z"), items: [{ n: 1 }] })).toEqual({
      __type: "dict",
      __var: {
        when: { __type: "datetime", __var: 1767225600 },
        items: [{ __type: "dict", __var: { n: 1 } }],
      },
    });
  });

  it.each([
    ["a non-finite number", Number.NaN, /non-finite number/],
    ["an invalid Date", new Date("nope"), /invalid Date/],
    ["a function", () => undefined, /Cannot serialize a function/],
  ])("rejects %s", (_name, value, expected) => {
    expect(() => serializeValue(value)).toThrowError(expected);
  });
});

describe("unwrapTypeEncoding", () => {
  it("takes the __var of an encoded value", () => {
    expect(unwrapTypeEncoding({ __type: "timedelta", __var: 300 })).toBe(300);
  });

  it.each([
    ["a primitive", 5],
    ["a list", [1, 2]],
    ["an object that is not encoded", { __var: 1 }],
  ])("leaves %s alone", (_name, value) => {
    expect(unwrapTypeEncoding(value)).toEqual(value);
  });
});

describe("computeRelativeFileloc", () => {
  it.each([
    ["a file inside the bundle", "/bundles/app/dags/bundle.mjs", "/bundles/app", "dags/bundle.mjs"],
    ["a file at the bundle root", "/bundles/app/bundle.mjs", "/bundles/app", "bundle.mjs"],
    ["a file that is the bundle", "/bundles/app", "/bundles/app", "."],
    ["an unknown bundle path", "/bundles/app/bundle.mjs", "", "."],
    ["an unknown file", "", "/bundles/app", ""],
  ])("resolves %s", (_name, fileloc, bundlePath, expected) => {
    expect(computeRelativeFileloc(fileloc, bundlePath)).toBe(expected);
  });
});
