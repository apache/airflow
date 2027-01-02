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

import { fileURLToPath } from "node:url";

import { format, resolveConfig } from "prettier";
import { describe, expect, it } from "vitest";

import { SERIALIZATION_VERSION } from "../../src/generated/dag-schema-fields.js";
import { serializeDag } from "../../src/coordinator/serde.js";
import { Dag, finalizeDag, type TaskSpec } from "../../src/sdk/dag.js";
import type { XComSequence } from "../../src/sdk/xcom-sequence.js";
import { untyped } from "../helpers/casts.js";

type Json = Record<string, unknown>;

function serialize(dag: Dag): Json {
  return serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs") as Json;
}

/** The serialized tasks keyed by task id, unwrapped from their `operator` encoding. */
function tasksOf(serialized: Json): Map<string, Json> {
  const tasks = serialized["tasks"] as { __var: Json }[];
  return new Map(tasks.map(({ __var }) => [__var["task_id"] as string, __var]));
}

const ref = (taskId: string) => ({ task_id: taskId, key: "return_value" });
const xcomref = (body: unknown) => ({ __type: "xcomref", __var: body });
const dict = (value: unknown) => ({ __type: "dict", __var: value });

/** Two list producers and a handler to map, in a Dag of their own. */
function declare(spec?: TaskSpec) {
  const dag = new Dag("mapping");
  const files = dag.task("files", async (): Promise<string[]> => [" a.csv", "bb.csv "]);
  const others = dag.task("others", async (): Promise<string[]> => ["c.csv"]);
  const measure = dag.task(
    "measure",
    async ({ path, bucket }: { path: string; bucket: string }) => path.length + bucket.length,
    undefined,
    spec,
  );
  return { dag, files, others, measure };
}

/** The Dag the committed `mapped-dag.json` fixture holds: one task for each form of mapping. */
function declareFixtureDag(): Dag {
  const dag = new Dag("typescript_mapping_example", { queue: "typescript" });
  const files = dag.task("list_files", async (): Promise<string[]> => [" a.csv", "bb.csv "]);
  const others = dag.task("list_other_files", async (): Promise<string[]> => ["c.csv"]);
  const sizes = dag.task("list_sizes", async (): Promise<number[]> => [10]);
  const trim = (path: string) => path.trim();
  const measured = dag
    .task("measure", async ({ path, bucket }: { path: string; bucket: string }) => {
      return path.length + bucket.length;
    })
    .partial({ bucket: "raw" })
    .expand({ path: files.map(trim) });
  dag
    .task("picky", async ({ path }: { path: string }) => path)
    .expand({ path: files.concat(others).map(trim) });
  dag
    .task("grid", async ({ x, y }: { x: number; y: string }) => `${y}${x}`)
    .expand({ x: [1, 2], y: ["a", "b"] });
  dag
    .task("tag", async ({ entry }: { entry: [string, string] }) => entry.join("="))
    .expand({ entry: { env: "prod", team: "data" } });
  dag
    .task("pair", async ({ p }: { p: [string | null, number | null] }) => `${p[0]}:${p[1]}`)
    .expand({ p: files.zip(sizes, { padding: null }) });
  dag
    .task("sized", async ({ path, min = 5 }: { path: string; min?: number }) => path.length >= min)
    .expandKwargs([{ path: "a.csv" }, { path: "bb.csv", min: 10 }]);
  dag
    .task("locate", async ({ path, bucket }: { path: string; bucket: string }) => bucket + path)
    .partial({ bucket: "raw" })
    .expandKwargs(files.map((path) => ({ path: path.trim() })));
  dag.task("audit", async ({ size }: { size: number }) => size * 2).expand({ size: measured });
  const nulls = dag.task("nulls", async (): Promise<(string | null)[]> => ["x", null, "y"]);
  dag.task("show_null", async ({ v }: { v: string | null }) => String(v)).expand({ v: nulls });
  dag.task("summarize", async ({ sizes: all }: { sizes: XComSequence<number> }) => all.length(), {
    sizes: measured,
  });
  return dag;
}

/** The Dag the committed `mapped-loop-dag.json` fixture holds: mapped tasks in two loop bodies. */
function declareLoopFixtureDag(): Dag {
  const dag = new Dag("typescript_mapping_loop", { queue: "typescript" });
  const rounds = dag.taskGroup("rounds");
  const produce = rounds.task("produce", async (): Promise<number[]> => [1, 10]);
  const double = rounds
    .task("double", async ({ n }: { n: number }) => n * 2)
    .expand({ n: produce });
  const everyRound = rounds.loop({ maxIterations: 3 });
  dag.task("collect", async ({ values }: { values: XComSequence<number> }) => values.length(), {
    values: everyRound.all(double),
  });

  const grow = dag.taskGroup("grow");
  const seeds = grow.task("seed", async (): Promise<number[]> => [1, 2]);
  const step = grow.task("step", async ({ n }: { n: number }) => n + 1).expand({ n: seeds });
  const growth = grow.loop(
    async ({ values }: { values: XComSequence<number> }) => ({ stop: (await values.at(-1)) > 5 }),
    { values: step },
    { maxIterations: 6 },
  );
  growth.after(everyRound);
  dag.task("history", async ({ values }: { values: XComSequence<number> }) => values.length(), {
    values: growth.all(step),
  });
  return dag;
}

describe("a mapped task", () => {
  it("writes what Python's decorated mapped operator writes, for expand over literals", () => {
    const { dag, measure } = declare();
    measure.partial({ bucket: "raw" }).expand({ path: ["a.csv", "b.csv"] });

    expect(tasksOf(serialize(dag)).get("measure")).toEqual({
      task_id: "measure",
      task_type: "TypeScriptOperator",
      _task_module: "airflow.sdk.coordinators.node",
      language: "typescript",
      template_fields: [],
      is_stub: true,
      _needs_expansion: true,
      _is_mapped: true,
      _expand_input_attr: "op_kwargs_expand_input",
      _disallow_kwargs_override: false,
      op_kwargs_expand_input: {
        type: "dict-of-lists",
        value: dict({ path: ["a.csv", "b.csv"] }),
      },
      partial_kwargs: { op_kwargs: dict({ bucket: "raw" }), op_args: [] },
      _arg_bindings: [
        { name: "bucket", kind: "param" },
        { name: "path", kind: "param" },
      ],
    });
  });

  it("does not mark an unmapped task, which reads no expand input", () => {
    const { dag, files, measure } = declare();
    measure.partial({ bucket: "raw" }).expand({ path: files });

    const task = tasksOf(serialize(dag)).get("files")!;

    expect(task["_needs_expansion"]).toBe(false);
    expect(task).not.toHaveProperty("_is_mapped");
    expect(task).not.toHaveProperty("op_kwargs_expand_input");
  });

  it("is a dict of lists with every expanded argument, in the order they were written", () => {
    const { dag, measure } = declare();
    measure.expand({ path: ["a.csv"], bucket: ["raw", "eu"] });

    const task = tasksOf(serialize(dag)).get("measure")!;

    expect(task["op_kwargs_expand_input"]).toEqual({
      type: "dict-of-lists",
      value: dict({ path: ["a.csv"], bucket: ["raw", "eu"] }),
    });
    expect(
      Object.keys(((task["op_kwargs_expand_input"] as Json)["value"] as Json)["__var"] as Json),
    ).toEqual(["path", "bucket"]);
    expect(task["_arg_bindings"]).toEqual([
      { name: "path", kind: "param" },
      { name: "bucket", kind: "param" },
    ]);
  });

  it("expands over a record as its dict", () => {
    const dag = new Dag("d");
    dag
      .task("tag", async ({ entry }: { entry: [string, string] }) => entry.join("="))
      .expand({ entry: { env: "prod", team: "data" } });

    expect(tasksOf(serialize(dag)).get("tag")!["op_kwargs_expand_input"]).toEqual({
      type: "dict-of-lists",
      value: dict({ entry: dict({ env: "prod", team: "data" }) }),
    });
  });

  it("expands over an upstream as the outermost xcomref", () => {
    const { dag, files, measure } = declare();
    measure.partial({ bucket: "raw" }).expand({ path: files });

    expect(tasksOf(serialize(dag)).get("measure")!["op_kwargs_expand_input"]).toEqual({
      type: "dict-of-lists",
      value: dict({ path: xcomref(ref("files")) }),
    });
  });

  it("writes each map callable as its source text, in call order, with a bare nested ref", () => {
    const { dag, files, measure } = declare();
    const trim = (path: string) => path.trim();
    measure
      .partial({ bucket: "raw" })
      .expand({ path: files.map(trim).map((path) => path.toLowerCase()) });

    const input = tasksOf(serialize(dag)).get("measure")!["op_kwargs_expand_input"] as Json;
    const source = ((input["value"] as Json)["__var"] as Json)["path"] as {
      __type: string;
      __var: { type: string; arg: unknown; callables: string[] };
    };

    expect(source.__type).toBe("xcomref");
    expect(source.__var).toMatchObject({ type: "map", arg: ref("files") });
    expect(source.__var.callables).toHaveLength(2);
    expect(source.__var.callables[0]).toBe(trim.toString());
    expect(source.__var.callables[1]).toContain("toLowerCase");
  });

  it("writes a zip with its padding, and without when none was set", () => {
    const dag = new Dag("d");
    const files = dag.task("files", async (): Promise<string[]> => []);
    const sizes = dag.task("sizes", async (): Promise<number[]> => []);
    const pair = dag.task("pair", async (_: { p: [string | null, number | null] }) => 1);
    pair.expand({ p: files.zip(sizes, { padding: null }) });
    const bare = dag.task("bare", async (_: { p: [string, number] }) => 1);
    bare.expand({ p: files.zip(sizes) });

    const tasks = tasksOf(serialize(dag));

    expect(tasks.get("pair")!["op_kwargs_expand_input"]).toEqual({
      type: "dict-of-lists",
      value: dict({
        p: xcomref({ type: "zip", args: [ref("files"), ref("sizes")], fillvalue: null }),
      }),
    });
    const bareSource = (
      ((tasks.get("bare")!["op_kwargs_expand_input"] as Json)["value"] as Json)["__var"] as Json
    )["p"] as { __var: Json };
    expect(bareSource.__var).not.toHaveProperty("fillvalue");
  });

  it("writes a concat, and a concat nested in a zip and a map", () => {
    const { dag, files, others, measure } = declare();
    const more = dag.task("more", async (): Promise<string[]> => []);
    measure.partial({ bucket: "raw" }).expand({ path: files.concat(others) });
    const paired = dag.task("paired", async (_: { p: [string, string] }) => 1);
    paired.expand({ p: files.zip(others.concat(more)) });
    const upper = dag.task("upper", async (_: { path: string }) => 1);
    upper.expand({ path: files.concat(others).map((path) => path.toUpperCase()) });

    const tasks = tasksOf(serialize(dag));
    const concat = { type: "concat", args: [ref("files"), ref("others")] };

    expect(tasks.get("measure")!["op_kwargs_expand_input"]).toEqual({
      type: "dict-of-lists",
      value: dict({ path: xcomref(concat) }),
    });
    expect(tasks.get("paired")!["op_kwargs_expand_input"]).toEqual({
      type: "dict-of-lists",
      value: dict({
        p: xcomref({
          type: "zip",
          args: [ref("files"), { type: "concat", args: [ref("others"), ref("more")] }],
        }),
      }),
    });
    const mapped = (
      ((tasks.get("upper")!["op_kwargs_expand_input"] as Json)["value"] as Json)["__var"] as Json
    )["path"] as { __var: Json };
    expect(mapped.__var).toMatchObject({ type: "map", arg: concat });
  });

  it("writes expandKwargs over a literal list as a list of dicts, with one kwargs binding", () => {
    const dag = new Dag("d");
    dag
      .task(
        "sized",
        async ({ path, min = 5 }: { path: string; min?: number }) => path.length >= min,
      )
      .expandKwargs([{ path: "a.csv" }, { path: "bb.csv", min: 10 }]);

    expect(tasksOf(serialize(dag)).get("sized")).toMatchObject({
      _disallow_kwargs_override: true,
      op_kwargs_expand_input: {
        type: "list-of-dicts",
        value: [dict({ path: "a.csv" }), dict({ path: "bb.csv", min: 10 })],
      },
      partial_kwargs: { op_kwargs: dict({}), op_args: [] },
      _arg_bindings: [{ kind: "kwargs" }],
    });
  });

  it("writes expandKwargs over an upstream, or a map of one, as an xcomref", () => {
    const { dag, files } = declare();
    const rows = dag.task("rows", async (): Promise<{ path: string }[]> => []);
    const read = dag.task("read", async (_: { path: string; bucket: string }) => 1);
    read.partial({ bucket: "raw" }).expandKwargs(rows);
    const locate = dag.task("locate", async (_: { path: string }) => 1);
    locate.expandKwargs(files.map((path) => ({ path: path.trim() })));

    const tasks = tasksOf(serialize(dag));

    expect(tasks.get("read")).toMatchObject({
      op_kwargs_expand_input: { type: "list-of-dicts", value: xcomref(ref("rows")) },
      partial_kwargs: { op_kwargs: dict({ bucket: "raw" }) },
      _arg_bindings: [{ name: "bucket", kind: "param" }, { kind: "kwargs" }],
    });
    const mapped = (tasks.get("locate")!["op_kwargs_expand_input"] as Json)["value"] as {
      __var: Json;
    };
    expect(mapped.__var).toMatchObject({ type: "map", arg: ref("files") });
  });

  it("writes depends_on_past in partial_kwargs for waitForDownstream, as Python does", () => {
    const dag = new Dag("d");
    dag
      .task("measure", async (_: { path: string }) => 1, undefined, { waitForDownstream: true })
      .expand({ path: ["a"] });

    expect(tasksOf(serialize(dag)).get("measure")!["partial_kwargs"]).toMatchObject({
      wait_for_downstream: true,
      depends_on_past: true,
    });
  });

  it("writes a partial that holds an upstream as an xcomref in its op_kwargs", () => {
    const { dag, files, measure } = declare();
    const bucket = dag.task("bucket", async (): Promise<string> => "raw");
    measure.partial({ bucket }).expand({ path: files });

    expect(tasksOf(serialize(dag)).get("measure")!["partial_kwargs"]).toMatchObject({
      op_kwargs: dict({ bucket: xcomref(ref("bucket")) }),
    });
  });

  it("gives an unmapped task that reads it whole a sequence binding", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    dag.task("summarize", async (_: { sizes: XComSequence<number>; label: string }) => 1, {
      sizes,
      label: "all",
    });

    expect(tasksOf(serialize(dag)).get("summarize")!["_arg_bindings"]).toEqual([
      { name: "sizes", kind: "sequence", task_id: "measure" },
      { name: "label", kind: "literal", value: "all" },
    ]);
  });

  describe("downstream_task_ids", () => {
    it("has an edge from every task its expand sources read, however deep", () => {
      const { dag, files, others, measure } = declare();
      const sizes = dag.task("sizes", async (): Promise<number[]> => []);
      measure.partial({ bucket: "raw" }).expand({ path: files.concat(others).map((p) => p) });
      const pair = dag.task("pair", async (_: { p: [string, number] }) => 1);
      pair.expand({ p: files.zip(sizes) });

      const tasks = tasksOf(serialize(dag));

      expect(tasks.get("files")!["downstream_task_ids"]).toEqual(["measure", "pair"]);
      expect(tasks.get("others")!["downstream_task_ids"]).toEqual(["measure"]);
      expect(tasks.get("sizes")!["downstream_task_ids"]).toEqual(["pair"]);
    });

    it("has an edge from a task a partial or a kwargs source reads, and to a reduce", () => {
      const { dag, files, measure } = declare();
      const bucket = dag.task("bucket", async (): Promise<string> => "raw");
      const sizes = measure.partial({ bucket }).expand({ path: files });
      const rows = dag.task("rows", async (): Promise<{ n: number }[]> => []);
      const each = dag.task("each", async (_: { n: number }) => 1);
      each.expandKwargs(rows);
      dag.task("summarize", async (_: { sizes: XComSequence<number> }) => 1, { sizes });

      const tasks = tasksOf(serialize(dag));

      expect(tasks.get("bucket")!["downstream_task_ids"]).toEqual(["measure"]);
      expect(tasks.get("rows")!["downstream_task_ids"]).toEqual(["each"]);
      expect(tasks.get("measure")!["downstream_task_ids"]).toEqual(["summarize"]);
    });

    it("has an edge from a mapped task that another mapped task expands over", () => {
      const { dag, files, measure } = declare();
      const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
      dag.task("audit", async (_: { size: number }) => 1).expand({ size: sizes });

      expect(tasksOf(serialize(dag)).get("measure")!["downstream_task_ids"]).toEqual(["audit"]);
    });
  });

  describe("settings", () => {
    it("go to partial_kwargs under the operator argument's name, and start_date stays on the task", () => {
      const startDate = new Date("2026-01-01T00:00:00Z");
      const { dag, files, measure } = declare({
        retries: 2,
        queue: "q",
        owner: "me",
        triggerRule: "all_done",
        executionTimeout: 30,
        taskDisplayName: "Shown",
        docMd: "hello",
        startDate,
        maxActiveTisPerDagrun: 2,
      });
      measure.partial({ bucket: "raw" }).expand({ path: files });

      const task = tasksOf(serialize(dag)).get("measure")!;

      expect(task["partial_kwargs"]).toEqual({
        op_kwargs: dict({ bucket: "raw" }),
        op_args: [],
        retries: 2,
        queue: "q",
        owner: "me",
        trigger_rule: "all_done",
        execution_timeout: { __type: "timedelta", __var: 30 },
        task_display_name: "Shown",
        doc_md: "hello",
        max_active_tis_per_dagrun: 2,
      });
      expect(task["start_date"]).toBe(1767225600);
      for (const key of ["retries", "queue", "trigger_rule", "_task_display_name", "doc_md"]) {
        expect(task).not.toHaveProperty(key);
      }
    });

    it("take the Dag's queue when the task names none, as an unmapped task does", () => {
      const dag = new Dag("d", { queue: "typescript" });
      dag.task("measure", async (_: { path: string }) => 1).expand({ path: ["a"] });

      expect(tasksOf(serialize(dag)).get("measure")!["partial_kwargs"]).toMatchObject({
        queue: "typescript",
      });
    });

    it("keep a value the author set, even at its default, and leave out one left unset", () => {
      // Airflow fills a missing partial_kwargs field from its config, so an explicit default is written.
      const { dag, files, measure } = declare({ retries: 0, queue: "default" });
      measure.partial({ bucket: "raw" }).expand({ path: files });

      expect(tasksOf(serialize(dag)).get("measure")!["partial_kwargs"]).toEqual({
        op_kwargs: dict({ bucket: "raw" }),
        op_args: [],
        retries: 0,
        queue: "default",
      });
    });

    it("keep returns_dag_result on the task, outside partial_kwargs, as Python's @result does", () => {
      const { dag, files, measure } = declare({ returnsDagResult: true });
      measure.partial({ bucket: "raw" }).expand({ path: files });

      const task = tasksOf(serialize(dag)).get("measure")!;

      expect(task["returns_dag_result"]).toBe(true);
      expect(task["partial_kwargs"]).not.toHaveProperty("returns_dag_result");
    });

    it("keep the params on the task, outside partial_kwargs, as Python's _serialize_node does", () => {
      const { dag, files, measure } = declare({ params: { region: { value: "us" } } });
      measure.partial({ bucket: "raw" }).expand({ path: files });

      const task = tasksOf(serialize(dag)).get("measure")!;

      expect(task["partial_kwargs"]).not.toHaveProperty("params");
      expect(task["params"]).toEqual([
        ["region", expect.objectContaining({ default: "us", source: "task" })],
      ]);
    });
  });

  it("serializes to the same JSON twice, the keys in the order they were written", () => {
    const dag = declareFixtureDag();

    expect(JSON.stringify(serialize(dag))).toBe(JSON.stringify(serialize(dag)));
  });

  it("rejects a literal that JSON cannot carry when the task is expanded", () => {
    const { measure } = declare();

    expect(() =>
      measure.partial({ bucket: "raw" }).expand({ path: untyped<never>([new Date(0)]) }),
    ).toThrowError(
      /Input "path" of task "measure" of Dag "mapping" holds a Date at \[0\], which JSON cannot carry/,
    );
  });

  it("rejects a zip padding that JSON cannot carry when the zip is built", () => {
    const { files, others } = declare();

    expect(() => files.zip(others, { padding: untyped<never>(new Date(0)) })).toThrowError(
      /zip\(\) padding holds a Date/,
    );
  });

  it("writes a partial argument that reads every iteration of a loop as the loop task's reference", () => {
    const dag = new Dag("d");
    const group = dag.taskGroup("g");
    const produced = group.task("produce", async () => 1);
    const loop = group.loop({ maxIterations: 2 });
    const measure = dag.task(
      "measure",
      async (_: { path: string; all: XComSequence<number> }) => 1,
    );
    measure.partial({ all: loop.all(produced) }).expand({ path: ["a"] });

    const tasks = (serialize(dag)["tasks"] as { __var: Record<string, unknown> }[]).map(
      ({ __var }) => __var,
    );
    const task = tasks.find((t) => t["task_id"] === "measure")!;
    expect(task["partial_kwargs"]).toMatchObject({
      op_kwargs: {
        __type: "dict",
        __var: { all: { __type: "xcomref", __var: { task_id: "g.produce", key: "return_value" } } },
      },
    });
    expect(task["_arg_bindings"]).toEqual([
      { name: "all", kind: "param" },
      { name: "path", kind: "param" },
    ]);
  });

  it("is placed in a task group under its prefixed id, like any task", () => {
    const dag = new Dag("d");
    const group = dag.taskGroup("g");
    group.task("measure", async (_: { path: string }) => 1).expand({ path: ["a"] });

    const serialized = serialize(dag);

    expect(tasksOf(serialized).get("g.measure")).toMatchObject({ _is_mapped: true });
    expect((serialized["task_group"] as Json)["children"]).toMatchObject({
      g: ["taskgroup", { children: { "g.measure": ["operator", "g.measure"] } }],
    });
  });

  it("serializes the example Dag as the fixture core's mapped task checks read", async () => {
    const dag = declareFixtureDag();
    finalizeDag(dag);
    const path = fileURLToPath(new URL("../fixtures/mapped-dag.json", import.meta.url));
    const payload = {
      __version: SERIALIZATION_VERSION,
      dag: serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs"),
    };

    // Formatted as the repository formats JSON, so `format:check` accepts the file as written.
    const text = await format(JSON.stringify(payload), {
      ...(await resolveConfig(path)),
      parser: "json",
    });

    await expect(text).toMatchFileSnapshot(path);
  });

  it("serializes mapped tasks in a loop body as the fixture core's loop checks read", async () => {
    const dag = declareLoopFixtureDag();
    finalizeDag(dag);
    const path = fileURLToPath(new URL("../fixtures/mapped-loop-dag.json", import.meta.url));
    const payload = {
      __version: SERIALIZATION_VERSION,
      dag: serializeDag(dag, "/bundles/app/bundle.mjs", "bundle.mjs"),
    };

    const text = await format(JSON.stringify(payload), {
      ...(await resolveConfig(path)),
      parser: "json",
    });

    await expect(text).toMatchFileSnapshot(path);
  });
});
