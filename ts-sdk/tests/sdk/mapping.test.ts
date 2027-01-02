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

import { describe, expect, expectTypeOf, it, vi } from "vitest";

import type { TaskClient } from "../../src/sdk/client.js";
import {
  Dag,
  finalizeDag,
  getDagOrderEdges,
  getDagTaskInputs,
  getDagTaskMappings,
  getDagTaskRecords,
  isTaskRef,
  Label,
  type TaskRef,
} from "../../src/sdk/dag.js";
import {
  getMapFunctions,
  getSourceNode,
  isMappedTaskRef,
  type MappedTaskRef,
  type MapSource,
  type SourceNode,
  type ZipSource,
} from "../../src/sdk/mapping.js";
import { isSkipError, SkipError } from "../../src/sdk/skip.js";
import { runInTaskScope, type TaskContext } from "../../src/sdk/task.js";
import { triggerDagRun } from "../../src/sdk/trigger-dag-run.js";
import type { XComSequence } from "../../src/sdk/xcom-sequence.js";
import { untyped } from "../helpers/casts.js";

/** A source tree as plain data: a task id for a reference, otherwise what the node wraps. */
function shapeOf(node: SourceNode): unknown {
  switch (node.kind) {
    case "ref":
      return node.taskId;
    case "map":
      return { map: shapeOf(node.arg), fns: node.fns };
    case "zip":
      return {
        zip: node.args.map(shapeOf),
        ...(node.padding === undefined ? {} : { padding: node.padding.value }),
      };
    case "concat":
      return { concat: node.args.map(shapeOf) };
  }
}

const shape = (source: unknown) => shapeOf(getSourceNode(source)!);

const measureFn = async ({ path, bucket }: { path: string; bucket: string }) =>
  path.length + bucket.length;

function declare() {
  const dag = new Dag("mapping");
  const files = dag.task("list_files", async (): Promise<string[]> => ["a.csv", "b.csv"]);
  const other = dag.task("list_other", async (): Promise<string[]> => ["c.csv"]);
  const measure = dag.task("measure", measureFn);
  return { dag, files, other, measure };
}

describe("expand", () => {
  it("records the call, and hands back a mapped task's reference", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });

    expectTypeOf(sizes).toEqualTypeOf<MappedTaskRef<number>>();
    expect(isMappedTaskRef(sizes)).toBe(true);
    expect(sizes).toMatchObject({ dagId: "mapping", taskId: "measure" });
    const mapping = getDagTaskMappings(dag).get("measure")!;
    expect(mapping.partial).toEqual({ bucket: "raw" });
    expect(Object.keys(mapping.expand!)).toEqual(["path"]);
    expect(mapping.expand!["path"]).toBe(files);
    expect(mapping.expandKwargs).toBeUndefined();
    // Expanding places the task, so the Dag read does not report it as never expanded.
    expect(getDagTaskInputs(dag).get("measure")).toEqual({ bucket: "raw" });
    expect(() => finalizeDag(dag)).not.toThrow();
  });

  it("expands without partial, in the order the keys were written", () => {
    const { dag, measure } = declare();
    measure.expand({ path: ["a.csv"], bucket: ["raw", "eu"] });

    const mapping = getDagTaskMappings(dag).get("measure")!;

    expect(mapping.partial).toEqual({});
    expect(mapping.expand).toEqual({ path: ["a.csv"], bucket: ["raw", "eu"] });
    expect(Object.keys(mapping.expand!)).toEqual(["path", "bucket"]);
  });

  it("expands over literal lists and records", () => {
    const dag = new Dag("literals");
    const tag = dag.task("tag", async ({ entry, n }: { entry: [string, string]; n: number }) => {
      void entry;
      return n;
    });
    tag.expand({ entry: { env: "prod", team: "data" }, n: [1, 2] });

    expect(getDagTaskMappings(dag).get("tag")!.expand).toEqual({
      entry: { env: "prod", team: "data" },
      n: [1, 2],
    });
  });

  it("records a partial that holds an upstream as an input of the task", () => {
    const { dag, files, measure } = declare();
    const bucket = dag.task("pick_bucket", async () => "raw");
    measure.partial({ bucket }).expand({ path: files });

    expect(getDagTaskInputs(dag).get("measure")).toEqual({ bucket });
  });

  it("is a mapped task whatever the settings, which the record leaves alone", () => {
    const dag = new Dag("settings");
    const measure = dag.task(
      "measure",
      async ({ path }: { path: string }) => path.length,
      undefined,
      { retries: 3, queue: "ts" },
    );
    measure.expand({ path: ["a", "bb"] });

    expect(getDagTaskRecords(dag).get("measure")!.spec).toEqual({ retries: 3, queue: "ts" });
  });
});

describe("map, zip and concat", () => {
  it("records the tree a source reads, with map() as the outermost wrapper", () => {
    const { files, other } = declare();
    const trim = (path: string) => path.trim();
    const upper = (path: string) => path.toUpperCase();

    expect(shape(files)).toBe("list_files");
    expect(shape(files.map(trim))).toEqual({ map: "list_files", fns: [trim] });
    expect(shape(files.map(trim).map(upper))).toEqual({ map: "list_files", fns: [trim, upper] });
    expect(shape(files.concat(other).map(trim))).toEqual({
      map: { concat: ["list_files", "list_other"] },
      fns: [trim],
    });
    expect(shape(files.zip(other, { padding: null }))).toEqual({
      zip: ["list_files", "list_other"],
      padding: null,
    });
    expect(shape(files.zip(other))).toEqual({ zip: ["list_files", "list_other"] });
  });

  it("flattens chained concat() calls, and nests a concat() result given to another", () => {
    const { dag, files, other } = declare();
    const third = dag.task("list_third", async (): Promise<string[]> => []);

    expect(shape(files.concat(other).concat(third))).toEqual({
      concat: ["list_files", "list_other", "list_third"],
    });
    expect(shape(files.concat(other.concat(third)))).toEqual({
      concat: ["list_files", { concat: ["list_other", "list_third"] }],
    });
  });

  it("zips a mapped task, and a concat() result", () => {
    const { files, other, measure } = declare();
    const sizes = measure.expand({ path: files, bucket: ["raw"] });

    expect(shape(files.zip(sizes, { padding: null }))).toEqual({
      zip: ["list_files", "measure"],
      padding: null,
    });
    expect(shape(files.zip(files.concat(other)))).toEqual({
      zip: ["list_files", { concat: ["list_files", "list_other"] }],
    });
    expect(shape(sizes.concat(sizes))).toEqual({ concat: ["measure", "measure"] });
  });

  it("goes into expand and expandKwargs as the source of the argument", () => {
    const { dag, files, other, measure } = declare();
    const toArgs = (path: string) => ({ path });
    measure.partial({ bucket: "raw" }).expandKwargs(files.map(toArgs));
    const pair = dag.task("pair", async (_: { p: [string, string] }) => undefined);
    pair.expand({ p: files.zip(other) });

    expect(shape(getDagTaskMappings(dag).get("measure")!.expandKwargs)).toEqual({
      map: "list_files",
      fns: [toArgs],
    });
    expect(shape(getDagTaskMappings(dag).get("pair")!.expand!["p"])).toEqual({
      zip: ["list_files", "list_other"],
    });
  });
});

describe("getMapFunctions", () => {
  it("gives the functions of the outermost map(), in call order", () => {
    const { files, other } = declare();
    const trim = (path: string) => path.trim();
    const upper = (path: string) => path.toUpperCase();

    expect(getMapFunctions(files.map(trim).map(upper))).toEqual([trim, upper]);
    expect(getMapFunctions(files.concat(other).map(trim))).toEqual([trim]);
  });

  it.each([
    ["a reference", () => declare().files],
    ["a concat() result", () => declare().files.concat(declare().other)],
    ["a literal list", () => ["a", "b"]],
    ["nothing", () => undefined],
  ])("gives none for %s", (_label, make) => {
    expect(getMapFunctions(make())).toEqual([]);
  });
});

describe("expandKwargs", () => {
  it("records a literal list of objects, and the partial beside it", () => {
    const { dag, measure } = declare();
    measure.partial({ bucket: "raw" }).expandKwargs([{ path: "a.csv" }, { path: "b.csv" }]);

    const mapping = getDagTaskMappings(dag).get("measure")!;

    expect(mapping.partial).toEqual({ bucket: "raw" });
    expect(mapping.expandKwargs).toEqual([{ path: "a.csv" }, { path: "b.csv" }]);
    expect(mapping.expand).toBeUndefined();
  });

  it("takes a task's reference as the source of the objects", () => {
    const { dag, files, measure } = declare();
    const rows = dag.task("rows", async (): Promise<{ path: string; bucket: string }[]> => []);
    measure.expandKwargs(rows);

    expect(getDagTaskMappings(dag).get("measure")!.expandKwargs).toBe(rows);
    expect(files).toBeDefined();
  });

  it("fails a literal object that gives a key partial() already sets", () => {
    const { measure } = declare();

    expect(() =>
      measure
        .partial({ bucket: "raw" })
        .expandKwargs([{ path: "a" }, untyped<never>({ path: "b", bucket: "eu" })]),
    ).toThrow(/expandKwargs\(\) of task "measure" gives "bucket", which partial\(\) already sets/);
  });
});

describe("a reduce", () => {
  it("reads a mapped task whole, as an input of the task that takes a sequence", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    dag.task(
      "summarize",
      async ({ sizes }: { sizes: XComSequence<number> }) => {
        return sizes.length();
      },
      { sizes },
    );

    expect(getDagTaskInputs(dag).get("summarize")).toEqual({ sizes });
  });

  it("is also a partial argument, beside an expanded one", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const report = dag.task(
      "report",
      async (_: { sizes: XComSequence<number>; format: string }) => undefined,
    );
    report.partial({ sizes }).expand({ format: ["csv", "pdf"] });

    expect(getDagTaskInputs(dag).get("report")).toEqual({ sizes });
  });

  it("takes a mapped task's reference for an optional sequence argument too", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const report = async ({ sizes: read }: { sizes?: XComSequence<number> }) =>
      (await read?.length()) ?? 0;

    expect(() => dag.task("report", report, { sizes })).not.toThrow();
    // @ts-expect-error a sequence of numbers does not take a mapped task's strings.
    dag.task("bad", report, { sizes: untyped<MappedTaskRef<string>>(sizes) });
  });

  it("must be the reference this Dag handed out", () => {
    const { dag } = declare();
    const summarize = async (_: { sizes: XComSequence<number> }) => 1;
    const elsewhere = new Dag("elsewhere");
    const foreign = elsewhere
      .task("measure", async (_: { path: string }) => 1)
      .expand({ path: ["a"] });
    const twinDag = new Dag("mapping");
    const twin = twinDag.task("measure", async (_: { path: string }) => 1).expand({ path: ["a"] });

    expect(() => dag.task("summarize", summarize, { sizes: foreign })).toThrow(
      /comes from Dag "elsewhere"/,
    );
    expect(() => dag.task("summarize", summarize, { sizes: untyped<never>(twin) })).toThrow(
      /was not returned by this Dag's "measure"/,
    );
  });
});

describe("refusals", () => {
  it("keeps map() outermost", () => {
    const { files } = declare();
    const mapped = untyped<TaskRef<string[]>>(files.map((path) => path));

    expect(() => files.zip(mapped)).toThrow(/not a map\(\) or zip\(\) result; call map\(\) last/);
    expect(() => files.concat(mapped)).toThrow(/not a map\(\) or zip\(\) result/);
  });

  it("keeps a zip() out of a zip()", () => {
    const { files, other } = declare();
    const zipped = untyped<TaskRef<string[]>>(files.zip(other));

    expect(() => files.zip(zipped)).toThrow(/not a map\(\) or zip\(\) result/);
  });

  it("takes no async map callable, and no other kind of map callable", () => {
    const { files } = declare();
    // A compile error too: MapCallable rejects a callable returning a promise.
    const asyncCallable = untyped<never>(async (path: string) => path);

    expect(() => files.map(asyncCallable)).toThrow(/cannot be async/);
    expect(() => files.map(untyped<never>("trim"))).toThrow(/takes a function of one element/);
  });

  it("refuses an empty slot in a padding, which would become null", () => {
    const { files, other } = declare();

    // eslint-disable-next-line no-sparse-arrays
    expect(() => files.zip(other, { padding: untyped<never>([1, , 2]) })).toThrow(
      "zip() padding holds an empty slot at [1], which the Dag would record as null; give every " +
        "element a value",
    );
  });

  it("takes a zip() or a concat() of one source, as Python does", () => {
    const { files } = declare();

    expect(shape((files.zip as (...others: unknown[]) => unknown)())).toEqual({
      zip: ["list_files"],
    });
    expect(shape((files.concat as (...others: unknown[]) => unknown)())).toEqual({
      concat: ["list_files"],
    });
  });

  it("takes no undefined padding", () => {
    const { files, other } = declare();

    expect(() => files.zip(other, { padding: untyped<never>(undefined) })).toThrow(/pad with null/);
    expect(() => files.zip(untyped<never>([1]))).toThrow(
      /takes a task's reference or a concat\(\) result, not object/,
    );
  });

  it("expands a task once", () => {
    const { files, measure } = declare();
    measure.expand({ path: files, bucket: ["raw"] });

    expect(() => measure.expand({ path: files, bucket: ["raw"] })).toThrow(/was already expanded/);
    expect(() => measure.partial({ bucket: "raw" }).expandKwargs([{ path: "a" }])).toThrow(
      /was already expanded/,
    );
  });

  it("places a task declared with its inputs, which then has nothing to expand", () => {
    const { dag } = declare();
    const placed = dag.task("measure_plain", measureFn, { path: "a", bucket: "b" });

    expect(placed).not.toHaveProperty("expand");
    expect(getDagTaskInputs(dag).get("measure_plain")).toEqual({ path: "a", bucket: "b" });
  });

  it("takes an argument from partial() or expand(), not both", () => {
    const { files, measure } = declare();

    expect(() =>
      measure.partial({ bucket: "raw" }).expand(untyped<never>({ path: files, bucket: ["eu"] })),
    ).toThrow(/given by both partial\(\) and expand\(\)/);
  });

  it("takes a source only in expand() and expandKwargs()", () => {
    const { dag, files, measure } = declare();

    expect(() =>
      dag.task("measure_plain", measureFn, {
        path: untyped<never>(files.map((p) => p)),
        bucket: "raw",
      }),
    ).toThrow(
      /receives a whole map\(\), zip\(\) or concat\(\) result; only an expand argument can use one/,
    );
    expect(() =>
      measure.partial({ bucket: untyped<never>(files.concat(files)) }).expand({ path: ["a"] }),
    ).toThrow(/Input "bucket" of task "measure" receives a whole map\(\), zip\(\) or concat\(\)/);
  });

  it("needs an argument to expand over", () => {
    const { measure } = declare();

    expect(() => measure.expand(untyped<never>({}))).toThrow(/names no argument to expand over/);
  });

  it("takes one object for expand() and partial()", () => {
    const { files, measure } = declare();

    expect(() => measure.expand(untyped<never>(files))).toThrow(
      /takes one object naming the arguments/,
    );
    expect(() => measure.expand(untyped<never>("path"))).toThrow(
      /takes one object naming the arguments/,
    );
    expect(() => measure.partial(untyped<never>(files))).toThrow(
      /takes one object naming its inputs/,
    );
  });

  it("needs elements to expand over", () => {
    const { dag, measure } = declare();

    expect(() => measure.expand({ path: untyped<never>("a.csv"), bucket: ["raw"] })).toThrow(
      /has no elements to expand over/,
    );
    const kwargs = dag.task("kwargs", async (_: { path: string }) => 1);
    expect(() => kwargs.expandKwargs(untyped<never>({ path: "a" }))).toThrow(
      /has no elements to expand over; give it a list of objects/,
    );
    expect(() => kwargs.expandKwargs(untyped<never>([1, 2]))).toThrow(
      /has no elements to expand over/,
    );
  });

  it("is not a literal inside an input", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const sink = async (_: { sizes: unknown }) => undefined;

    expect(() => dag.task("sink", sink, { sizes: untyped<never>([sizes]) })).toThrow(
      /holds a reference to "measure"/,
    );
  });

  it("is not a literal inside an expand source", () => {
    const { files, measure } = declare();

    expect(() => measure.expand({ path: untyped<never>([files]), bucket: ["raw"] })).toThrow(
      /holds a reference to "list_files" inside a literal value/,
    );
    expect(() =>
      measure.expand({ path: untyped<never>([files.map((p) => p)]), bucket: ["raw"] }),
    ).toThrow(/holds a reference to "list_files" inside a literal value/);
  });

  it("takes an upstream from another Dag object as no source", () => {
    const { measure } = declare();
    const { files } = declare();

    expect(() => measure.partial({ bucket: "raw" }).expand({ path: files })).toThrow(
      /was not returned by this Dag's "list_files"/,
    );
    const elsewhere = new Dag("elsewhere");
    const foreign = elsewhere.task("list_files", async (): Promise<string[]> => []);
    expect(() => measure.partial({ bucket: "raw" }).expand({ path: foreign })).toThrow(
      /comes from Dag "elsewhere", not "mapping"/,
    );
  });

  it("maps no operator task", () => {
    const dag = new Dag("operators");
    const trigger = dag.task("trigger", triggerDagRun({ dagId: "downstream" }));

    // An operator takes no inputs to expand, so dag.task places it and returns its reference.
    for (const method of ["expand", "expandKwargs", "partial"]) {
      expect(trigger).not.toHaveProperty(method);
    }
  });

  it("maps no setup or teardown", () => {
    const dag = new Dag("roles");
    const setup = dag.setup("prepare", async (_: { path: string }) => 1, { path: "a" });
    const teardown = dag.teardown("clean", async (_: { path: string }) => 1, { path: "a" });

    for (const method of ["expand", "expandKwargs", "partial"]) {
      expect(setup).not.toHaveProperty(method);
      expect(teardown).not.toHaveProperty(method);
    }
  });
});

describe("what tsc does not catch", () => {
  it("fails a partial that is never expanded, naming it", () => {
    const { dag, measure } = declare();
    measure.partial({ bucket: "raw" });

    expect(() => finalizeDag(dag)).toThrow(/partial\(\) of task "measure".*never expanded/);
  });

  it("places a task declared without its inputs and never expanded, with no inputs", () => {
    const { dag, measure } = declare();

    expect(() => finalizeDag(dag)).not.toThrow();
    expect(isTaskRef(measure)).toBe(true);
    expect(getDagTaskInputs(dag).get("measure")).toEqual({});
  });

  it("places a task whose handler's parameter is unused, which tsc types as a TaskRef", () => {
    const dag = new Dag("unused");
    const unused = dag.task("unused", async (_args) => 1);
    const after = dag.task("after", async () => 2);

    expectTypeOf(unused).toEqualTypeOf<TaskRef<number>>();
    expect(() => unused.before(after)).not.toThrow();
    expect(() => finalizeDag(dag)).not.toThrow();
    expect(getDagTaskInputs(dag).get("unused")).toEqual({});
  });

  it("refuses a read of an expanded task through the reference dag.task returned", () => {
    const { dag, files, measure } = declare();
    dag.task("reader", async (_: { size: unknown }) => 1, { size: untyped<never>(measure) });
    measure.partial({ bucket: "raw" }).expand({ path: files });

    expect(() => finalizeDag(dag)).toThrow(
      'Task "reader" of Dag "mapping" reads task "measure" through the reference dag.task ' +
        'returned, but "measure" is expanded; pass the reference expand() returned',
    );
  });

  it("leaves a partial taken twice alone once one of them is expanded", () => {
    const { dag, files, measure } = declare();
    measure.partial({ bucket: "eu" });
    measure.partial({ bucket: "raw" }).expand({ path: files });

    expect(() => finalizeDag(dag)).not.toThrow();
  });

  it.each([undefined, null])("refuses expandKwargs(%s), as Python raises TypeError", (source) => {
    const { measure } = declare();

    expect(() => measure.expandKwargs(untyped<never>(source))).toThrow(
      `expandKwargs() of task "measure" of Dag "mapping" takes a list of objects, a task's ` +
        `reference, or a map() or concat() result, not ${String(source)}`,
    );
  });

  it("says a reference from another copy of the SDK comes from that copy", () => {
    const { measure } = declare();
    const foreign = { dagId: "mapping", taskId: "list_files" };
    Object.defineProperty(foreign, Symbol.for("airflow.ts-sdk.TaskRef"), { value: true });

    expect(() => measure.expand(untyped<never>({ path: foreign, bucket: "raw" }))).toThrow(
      /Input "path" of task "measure" of Dag "mapping" comes from a different copy/,
    );
  });

  it("says why a handler whose only parameter has a default cannot be expanded", () => {
    const dag = new Dag("defaulted");
    const sized = dag.task("sized", async ({ min }: { min: number } = { min: 1 }) => min);

    expect(() => sized.expand({ min: [1, 2] })).toThrow(
      /cannot be expanded: its handler declares no parameter that JavaScript counts/,
    );
    expect(() => sized.expandKwargs([{ min: 1 }])).toThrow(/cannot be expanded/);
    expect(() => sized.partial({ min: 1 })).toThrow(/cannot be expanded/);
    const counted = dag.task("counted", async ({ min = 1 }: { min?: number }) => min);
    expect(() => counted.expand({ min: [1] })).not.toThrow();
  });

  it("fails an expand with no key, though every other argument is optional", () => {
    const dag = new Dag("optional");
    const sized = dag.task("sized", async ({ min = 5 }: { min?: number }) => min);

    expect(() => sized.expand({})).toThrow(/names no argument to expand over/);
    expect(() => sized.partial({ min: 1 }).expand(untyped<never>({}))).toThrow(
      /names no argument to expand over/,
    );
  });

  it("fails a task that expands over an upstream with triggerRule always", () => {
    const dag = new Dag("always");
    const files = dag.task("files", async (): Promise<string[]> => []);
    const always = { triggerRule: "always" } as const;
    const sized = dag.task("sized", async (_: { path: string }) => 1, undefined, always);
    const sizedMapped = dag.task(
      "sized_mapped",
      async (_: { path: string }) => 1,
      undefined,
      always,
    );

    expect(() => sized.expand({ path: files })).toThrow(/not allowed with trigger rule 'always'/);
    const ids = dag.task("ids", async (_: { path: string }) => "x").expand({ path: ["a"] });
    expect(() => sizedMapped.expand({ path: ids })).toThrow(/trigger rule 'always'/);
  });

  it("allows triggerRule always on expandKwargs over an upstream, as Python does", () => {
    const dag = new Dag("always_kwargs");
    const files = dag.task("files", async (): Promise<string[]> => []);
    const always = { triggerRule: "always" } as const;
    const overMap = dag.task("over_map", async (_: { path: string }) => 1, undefined, always);
    const overRef = dag.task("over_ref", async (_: { path: string }) => 1, undefined, always);

    expect(() => overMap.expandKwargs(files.map((path) => ({ path })))).not.toThrow();
    expect(() => overRef.expandKwargs(untyped<never>(files))).not.toThrow();
  });

  it("allows triggerRule always where nothing upstream is expanded over", () => {
    const dag = new Dag("always_literal");
    const sized = dag.task("sized", async (_: { path: string }) => 1, undefined, {
      triggerRule: "always",
    });

    expect(() => sized.expand({ path: ["a", "b"] })).not.toThrow();
  });

  it("fails a spec that still sets mapIndexTemplate, naming setRenderedMapIndex", () => {
    const dag = new Dag("template");

    expect(() =>
      // @ts-expect-error the option is gone from TaskSpec; the runtime check is for plain JavaScript.
      dag.task("sized", async () => 1, undefined, { mapIndexTemplate: "{{ x }}" }),
    ).toThrow(/mapIndexTemplate.*setRenderedMapIndex/);
  });
});

describe("a mapped task on an edge", () => {
  it("goes wherever a task reference goes, as either end", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const cleanup = dag.task("cleanup", async () => undefined);
    const notify = dag.task("notify", async () => undefined);
    const audit = dag.task("audit", async () => undefined);

    expect(sizes.before(cleanup)).toBe(sizes);
    expect(sizes.after(files)).toBe(sizes);
    notify.after(sizes);
    audit.after(Label.of("each").on(sizes));

    expect(getDagOrderEdges(dag)).toEqual(
      expect.arrayContaining([
        { upstream: "measure", downstream: "cleanup" },
        { upstream: "list_files", downstream: "measure" },
        { upstream: "measure", downstream: "notify" },
        { upstream: "measure", downstream: "audit", label: "each" },
      ]),
    );
  });

  it("must be the one this Dag handed out", () => {
    const { dag, files, measure } = declare();
    measure.partial({ bucket: "raw" }).expand({ path: files });
    const other = declare();
    const foreign = other.measure.partial({ bucket: "raw" }).expand({ path: other.files });
    const cleanup = dag.task("cleanup", async () => undefined);

    expect(() => cleanup.after(foreign)).toThrow(/comes from Dag|did not hand out/);
  });
});

describe("a mapped task as a branch target", () => {
  async function runDecider(dag: Dag, taskId: string, args: unknown = {}) {
    const skipDownstreamTasks = vi.fn(async () => undefined);
    const client = untyped<TaskClient>({ skipDownstreamTasks, setXCom: async () => undefined });
    const ctx = untyped<TaskContext>({ dagId: dag.dagId, taskId });
    const handler = getDagTaskRecords(dag).get(taskId)!.fn;
    const returned = await runInTaskScope({ ctx, client }, () =>
      (handler as (args: unknown) => Promise<unknown>)(args),
    );
    return { returned, skipDownstreamTasks };
  }

  it("is named by whenTrue and whenFalse, and skipped as a whole", async () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const fallback = dag.task("fallback", async () => undefined);
    dag
      .if(async () => false, undefined, { taskId: "gate" })
      .whenTrue(sizes)
      .whenFalse(fallback);

    finalizeDag(dag);
    const { skipDownstreamTasks } = await runDecider(dag, "gate");

    expect(skipDownstreamTasks).toHaveBeenCalledWith(["measure"]);
    expect(getDagOrderEdges(dag)).toEqual(
      expect.arrayContaining([
        { upstream: "gate", downstream: "measure" },
        { upstream: "gate", downstream: "fallback" },
      ]),
    );
  });

  it("is a case a switch can choose, and skip", async () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const fallback = dag.task("fallback", async () => undefined);
    dag
      .switch(async () => fallback, undefined, { taskId: "pick" })
      .case(sizes)
      .case(fallback);

    finalizeDag(dag);
    const { returned, skipDownstreamTasks } = await runDecider(dag, "pick");

    expect(returned).toBe("fallback");
    expect(skipDownstreamTasks).toHaveBeenCalledWith(["measure"]);
  });

  it("is a case a switch can choose to run", async () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const fallback = dag.task("fallback", async () => undefined);
    dag
      .switch(async () => sizes, undefined, { taskId: "pick" })
      .case(sizes)
      .case(fallback);

    finalizeDag(dag);
    const { returned, skipDownstreamTasks } = await runDecider(dag, "pick");

    expect(returned).toBe("measure");
    expect(skipDownstreamTasks).toHaveBeenCalledWith(["fallback"]);
  });

  it("takes each target once", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const branch = dag.switch(async () => sizes, undefined, { taskId: "pick" }).case(sizes);

    expect(() => branch.case(sizes)).toThrow(/lists "measure" twice/);
  });
});

describe("compile-time checks", () => {
  it("rejects what ADR-0016 and ts-sdk ADR-0004 say tsc rejects", () => {
    const { dag, files, other, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const total = async ({ n }: { n: number }) => n;
    const reduce = async ({ sizes }: { sizes: XComSequence<number> }) => {
      return sizes.length();
    };
    const anything = dag.task("anything", async (args: Record<string, number>) => args);

    // Nothing runs: this only has to compile or fail to.
    const compileOnly = () => {
      // @ts-expect-error the handler takes no "extra"
      measure.expand({ path: files, bucket: ["a"], extra: ["x"] });
      // @ts-expect-error a required key nobody gives
      measure.expand({ path: files });
      // @ts-expect-error partial and expand both give bucket
      measure.partial({ bucket: "raw" }).expand({ path: files, bucket: ["eu"] });
      // @ts-expect-error partial took every argument, so nothing is left to expand
      measure.partial({ path: "a", bucket: "raw" }).expand({});
      // @ts-expect-error a mapped task is not one value
      dag.task("total", total, { n: sizes });
      // @ts-expect-error a string has no elements to expand over
      measure.partial({ bucket: "raw" }).expand({ path: "a.csv" });
      // @ts-expect-error elements of the wrong type
      measure.partial({ bucket: "raw" }).expand({ path: [1, 2] });
      // @ts-expect-error a map() cannot be zipped
      files.zip(other.map((path) => path));
      // @ts-expect-error a zip() cannot be zipped
      files.zip(other.zip(files));
      // @ts-expect-error a zip() cannot be concatenated
      files.concat(other.zip(files));
      // @ts-expect-error a concat() offers only map() and concat()
      files.concat(other).zip(files);
      // @ts-expect-error a zip() offers only map()
      files.zip(other).concat(files);
      // @ts-expect-error a map() offers only map()
      files.map((path) => path).zip(other);
      // @ts-expect-error a map() result is not a whole argument
      dag.task("total", total, { n: files.map((path) => path.length) });
      // @ts-expect-error a map() result is not a partial() argument
      measure.partial({ bucket: files.map((path) => path) });
      // @ts-expect-error map() is for a reference with elements
      dag.task("total", total, { n: 1 }).map((n: number) => n);
      // @ts-expect-error a map() callable is synchronous
      files.map(async (path) => path);
      // @ts-expect-error an argument type with no known keys cannot be expanded
      anything.expand({ a: [1] });
      // @ts-expect-error an argument type with no known keys cannot be expanded
      anything.expandKwargs([{ a: 1 }]);
      // @ts-expect-error an argument type with no known keys cannot be expanded
      anything.partial({ a: 1 });
      // @ts-expect-error padding is a JSON value, which undefined is not
      files.zip(other, { padding: undefined });
      // Accepted: a reduce, where the argument is a sequence.
      dag.task("reduce", reduce, { sizes });
      // Accepted: a source in an expand.
      measure.partial({ bucket: "raw" }).expand({ path: files.zip(other).map(([a]) => a) });
      // Accepted: a mapped task, ordered against a task.
      sizes.before(dag.task("total", total, { n: 1 }));
    };
    void compileOnly;

    expectTypeOf(sizes).toEqualTypeOf<MappedTaskRef<number>>();
    // A concat() result is a source a zip() takes, whose element it contributes.
    expectTypeOf(files.zip(files.concat(other))).toEqualTypeOf<ZipSource<[string, string]>>();
    expectTypeOf(files.zip(sizes, { padding: null })).toEqualTypeOf<
      ZipSource<[string | null, number | null]>
    >();
    expectTypeOf(files.map((path) => path.length).map((n) => String(n))).toEqualTypeOf<
      MapSource<string>
    >();
    // A record's element is its [key, value] pair.
    const byName = dag.task("by_name", async (): Promise<Record<string, number>> => ({}));
    expectTypeOf(byName.map(([name, count]) => `${name}${count}`)).toEqualTypeOf<
      MapSource<string>
    >();
    // A task that can return undefined maps over what it did return, and nothing else.
    const maybe = dag
      .task("maybe", async ({ path }: { path: string }) => (path ? path.length : undefined))
      .expand({ path: files });
    expectTypeOf(maybe).toEqualTypeOf<MappedTaskRef<number>>();
    const nullable = dag
      .task("nullable", async ({ path }: { path: string }): Promise<string | null> => path)
      .expand({ path: files });
    expectTypeOf(nullable).toEqualTypeOf<MappedTaskRef<string | null>>();
    expect(compileOnly).toBeTypeOf("function");
  });
});

describe("what a call stores", () => {
  it("copies an expand record and its literal sources, so a later change reaches nothing", () => {
    const { dag, measure } = declare();
    const paths = ["a", "b"];
    const inputs: Record<string, unknown> = { path: paths, bucket: ["raw"] };
    measure.expand(untyped<never>(inputs));
    paths.push("c");
    inputs["extra"] = ["x"];

    expect(getDagTaskMappings(dag).get("measure")!.expand).toEqual({
      path: ["a", "b"],
      bucket: ["raw"],
    });
  });

  it("copies an expandKwargs list and each of its objects", () => {
    const { dag, measure } = declare();
    const first = { path: "a" };
    const items = [first];
    measure.partial({ bucket: "raw" }).expandKwargs(items);
    items.push({ path: "b" });
    first.path = "changed";

    expect(getDagTaskMappings(dag).get("measure")!.expandKwargs).toEqual([{ path: "a" }]);
  });

  it("copies a partial literal when partial() is called", () => {
    const { dag, files, measure } = declare();
    const bucket = { name: "raw" };
    const shared: Record<string, unknown> = { bucket };
    const partial = measure.partial(untyped<{ bucket: string }>(shared));
    bucket.name = "changed";
    shared["path"] = "added";
    partial.expand({ path: files });

    expect(getDagTaskMappings(dag).get("measure")!.partial).toEqual({ bucket: { name: "raw" } });
    expect(getDagTaskInputs(dag).get("measure")).toEqual({ bucket: { name: "raw" } });
  });

  it("leaves out a partial or expandKwargs key set to undefined, so the handler's default applies", () => {
    const { dag, measure } = declare();
    measure
      .partial(untyped<{ bucket: string }>({ bucket: undefined }))
      .expandKwargs(untyped<never>([{ path: "a", bucket: undefined }, { path: "b" }]));

    const mapping = getDagTaskMappings(dag).get("measure")!;
    expect(mapping.partial).toEqual({});
    expect(Object.keys(mapping.partial)).toEqual([]);
    expect(mapping.expandKwargs).toEqual([{ path: "a" }, { path: "b" }]);
    expect(Object.keys((mapping.expandKwargs as object[])[0]!)).toEqual(["path"]);
  });

  it("refuses an undefined or an empty slot inside literal data, which would become null", () => {
    const fresh = () => declare().measure;

    expect(() => fresh().expand(untyped<never>({ path: ["a", undefined], bucket: "raw" }))).toThrow(
      /Input "path" of task "measure" of Dag "mapping" holds undefined at \[1\]/,
    );
    // eslint-disable-next-line no-sparse-arrays
    expect(() => fresh().expand(untyped<never>({ path: ["a", , "c"], bucket: "raw" }))).toThrow(
      /holds an empty slot at \[1\]/,
    );
    expect(() =>
      fresh()
        .partial(untyped<{ bucket: string }>({ bucket: { name: undefined } }))
        .expand({ path: ["a"] }),
    ).toThrow(/holds undefined at name/);
    expect(() =>
      fresh().expandKwargs(untyped<never>([{ path: "a", bucket: { name: undefined } }])),
    ).toThrow(/Item 0 of expandKwargs\(\) of task "measure" .* holds undefined at bucket\.name/);
    expect(() =>
      fresh().expandKwargs(untyped<never>([{ path: "a", bucket: { "a.b": [undefined] } }])),
    ).toThrow(/holds undefined at bucket\["a\.b"\]\[0\]/);
    // eslint-disable-next-line no-sparse-arrays
    expect(() => fresh().expandKwargs(untyped<never>([{ path: "a" }, , { path: "b" }]))).toThrow(
      /expandKwargs\(\) of task "measure" of Dag "mapping" holds an empty slot at \[1\]/,
    );
  });

  it("types partial() keys set to undefined as left out, for expand to give", () => {
    const { files, measure } = declare();
    const optional = new Dag("optional").task("t", async (_: { path: string; min?: number }) => 1);
    const maybe = untyped<string | undefined>("raw");

    // Left out, so expand gives it, as the runtime does.
    expect(() =>
      measure.partial({ bucket: undefined }).expand({ path: files, bucket: ["raw"] }),
    ).not.toThrow();
    optional.partial({ min: undefined });
    // @ts-expect-error `bucket` is required, and a value that may be undefined could reach it so.
    declare().measure.partial({ bucket: maybe });
  });

  it("types expandKwargs elements as objects once partial() gives every argument", () => {
    const { measure } = declare();
    const given = measure.partial({ path: "a", bucket: "raw" });

    // Checked by tsc only: calling it would expand the task.
    const typeOnly = (): void => {
      // @ts-expect-error a number is no instance's arguments.
      given.expandKwargs(untyped<1[]>([1]));
    };
    void typeOnly;
    expect(() => given.expandKwargs([{}, {}])).not.toThrow();
  });

  it("narrows partial() of a union handler to the members its values fit", () => {
    const dag = new Dag("unions");
    type Measure = { kind: "count"; x: number } | { kind: "text"; x: string };
    type Send = { kind: "mail"; email: string } | { kind: "file"; path: string };
    const count = dag.task("count", async (_: Measure) => 1);
    const send = dag.task("send", async (_: Send) => 1);

    // Checked by tsc only: calling it would expand the task.
    const typeOnly = (): void => {
      // @ts-expect-error the count member takes a number for x.
      count.partial({ kind: "count" }).expand({ x: ["hello"] });
    };
    void typeOnly;
    expect(() => count.partial({ kind: "count" }).expand({ x: [1, 2] })).not.toThrow();
    expect(() => send.partial({ kind: "mail" }).expand({ email: ["a@example.com"] })).not.toThrow();
  });

  it("types expandKwargs elements as empty objects, not arrays, once partial() gives every argument", () => {
    const { measure } = declare();
    const given = measure.partial({ path: "a", bucket: "raw" });

    // Checked by tsc only: calling it would expand the task.
    const typeOnly = (): void => {
      // @ts-expect-error an array is no instance's arguments.
      given.expandKwargs([[1]]);
    };
    void typeOnly;
  });

  it("takes a mapped task's reference for a nullable sequence argument", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });
    const report = async ({ sizes: read }: { sizes: XComSequence<number> | null }) =>
      (await read?.length()) ?? 0;

    expect(() => dag.task("report", report, { sizes })).not.toThrow();
  });

  it("refuses an expand over a task whose value has no elements", () => {
    const dag = new Dag("elementless");
    const text = dag.task("text", async (): Promise<string> => "x");
    const maybe = dag.task("maybe", async (): Promise<string[] | null> => null);
    const nothing = dag.task("nothing", async (): Promise<undefined> => undefined);
    const rows = dag.task("rows", async (): Promise<{ path: string }[] | null> => null);
    const measure = dag.task("measure", async (_: { path: string }) => 1);

    // Checked by tsc only: calling it would expand the task.
    const typeOnly = (): void => {
      // @ts-expect-error a string has no elements to expand over.
      measure.expand({ path: text });
      // @ts-expect-error null has no elements to expand over.
      measure.expand({ path: maybe });
      // @ts-expect-error undefined has no elements to expand over.
      measure.expand({ path: nothing });
      // @ts-expect-error null has no objects to spread.
      measure.expandKwargs(rows);
    };
    void typeOnly;
  });

  it("types partial() of a union handler by every member's keys", () => {
    const dag = new Dag("union_keys");
    type Send = { account: string; email: string } | { account: string; path: string };
    type Kind = { kind: "email"; email: string } | { kind: "file"; path: string };
    const send = dag.task("send", async (_: Send) => 1);
    const kind = dag.task("kind", async (_: Kind) => 1);
    const email = untyped<string | undefined>("a@example.com");
    type Either = { kind: "a"; v: string } | { kind: "b"; v?: string };
    const either = dag.task("either", async (_: Either) => 1);

    expect(() =>
      send.partial({ account: "ops" }).expand({ email: ["a@example.com"] }),
    ).not.toThrow();
    // Checked by tsc only: calling it would take the partial.
    const typeOnly = (): void => {
      // @ts-expect-error `email` is required in its member, so undefined would reach the handler.
      kind.partial({ kind: "email", email });
      // @ts-expect-error `email` leaves only the email member, whose every argument is given.
      send.partial({ account: "ops", email: "a@example.com" }).expand({});
      // @ts-expect-error `account` is given already, and the email member takes nothing more.
      send.partial({ account: "ops", email: "a@example.com" }).expand({ account: ["x"] });
      // @ts-expect-error `v` is required in one member, so undefined would reach that handler.
      either.partial({ kind: "a", v: email });
    };
    void typeOnly;
  });

  it("refuses a mapped task for an argument that holds no sequence", () => {
    const { dag, files, measure } = declare();
    const sizes = measure.partial({ bucket: "raw" }).expand({ path: files });

    // Checked by tsc only: calling it would place the tasks.
    const typeOnly = (): void => {
      // @ts-expect-error an argument that is only null holds no sequence.
      dag.task("nulls", async (_: { a: null }) => 1, { a: sizes });
      // @ts-expect-error an argument typed never holds no sequence.
      dag.task("nevers", async (_: { a: never }) => 1, { a: sizes });
    };
    void typeOnly;
  });

  it("reads each literal's getters once", () => {
    const dag = new Dag("getters");
    const reads = { expand: 0, partial: 0, kwargs: 0 };
    const item = {
      get name() {
        reads.expand++;
        return "a";
      },
    };
    const bucket = {
      get name() {
        reads.partial++;
        return "raw";
      },
    };
    const kwargs = {
      get path() {
        reads.kwargs++;
        return "a";
      },
    };
    dag.task("e", async (_: { p: { name: string } }) => 1).expand({ p: [item] });
    dag
      .task("p", async (_: { path: string; bucket: { name: string } }) => 1)
      .partial({ bucket })
      .expand({ path: ["a"] });
    dag.task("k", async (_: { path: string }) => 1).expandKwargs([kwargs]);

    expect(reads).toEqual({ expand: 1, partial: 1, kwargs: 1 });
    const hidden = Object.defineProperty({ name: "b" }, "secret", {
      get() {
        throw new Error("a non-enumerable getter was read");
      },
      enumerable: false,
    });
    expect(() =>
      dag.task("h", async (_: { p: { name: string } }) => 1).expand({ p: [hidden] }),
    ).not.toThrow();
    expect(getDagTaskMappings(dag).get("e")!.expand).toEqual({ p: [{ name: "a" }] });
  });

  it("types every value of an object expanded as entries", () => {
    const dag = new Dag("entries");
    const tag = dag.task("tag", async ({ entry }: { entry: ["a", number] }) => entry[1]);
    const wrong = { a: 1, b: "wrong" };

    // Checked by tsc only: calling it would expand the task.
    const typeOnly = (): void => {
      // @ts-expect-error "b" holds a string where the handler takes a number.
      tag.expand({ entry: untyped<typeof wrong>(wrong) });
    };
    void typeOnly;
    expect(() => tag.expand({ entry: { a: 1 } })).not.toThrow();
  });

  it("copies a zip padding", () => {
    const { files, other } = declare();
    const padding = ["x"];
    const zipped = files.zip(other, { padding });
    padding.push("y");

    expect(shape(zipped)).toEqual({ zip: ["list_files", "list_other"], padding: ["x"] });
  });
});

describe("the keys of a call", () => {
  it("refuses an argument named __proto__ in expand, partial and expandKwargs", () => {
    const { measure } = declare();
    const withProto = (value: unknown) => JSON.parse(`{"__proto__": ${JSON.stringify(value)}}`);

    expect(() => measure.expand(untyped<never>({ path: ["a"], ...withProto(["b"]) }))).toThrow(
      /expand\(\) of task "measure" of Dag "mapping" names an argument "__proto__"/,
    );
    expect(() => measure.partial(untyped<never>(withProto("raw")))).toThrow(
      /partial\(\) of task "measure" of Dag "mapping" names an argument "__proto__"/,
    );
    expect(() =>
      measure.partial({ bucket: "raw" }).expandKwargs(untyped<never>([withProto("a")])),
    ).toThrow(/Item 0 of expandKwargs\(\) of task "measure" .* names an argument "__proto__"/);
  });

  it("refuses an expand argument keyed by a symbol", () => {
    const { measure } = declare();
    const inputs = { path: ["a"], bucket: ["raw"], [Symbol("hidden")]: ["x"] };

    expect(() => measure.expand(untyped<never>(inputs))).toThrow(
      /Input "Symbol\(hidden\)" of expand\(\) of task "measure" is keyed by a symbol/,
    );
  });
});

describe("zip and concat", () => {
  it("take a task that returns an array, not one that returns a record", () => {
    const dag = new Dag("records");
    const byName = dag.task("by_name", async (): Promise<Record<string, number>> => ({}));
    const names = dag.task("names", async (): Promise<string[]> => []);

    // Nothing runs: this only has to compile or fail to.
    const compileOnly = () => {
      // @ts-expect-error Python's zip has no position to read a record's entries by
      byName.zip(names);
      // @ts-expect-error Python's concat yields a record's keys
      byName.concat(names);
      // @ts-expect-error nor does a record go in as another source
      names.zip(byName);
      // @ts-expect-error nor into a concat
      names.concat(byName);
      // Accepted: map() reads a record's [key, value] entries.
      byName.map(([name, count]) => `${name}=${count}`);
    };
    expect(compileOnly).toBeTypeOf("function");
  });

  it("refuse a padding that is or holds an object", () => {
    const { files, other } = declare();

    expect(() => files.zip(other, { padding: untyped<never>({ a: 1 }) })).toThrow(
      /zip\(\) padding cannot be or hold an object/,
    );
    expect(() => files.zip(other, { padding: untyped<never>([1, [{ a: 1 }]]) })).toThrow(
      /zip\(\) padding cannot be or hold an object at \[1\]\[0\]/,
    );
    expect(() => files.zip(other, { padding: [1, ["a", null]] })).not.toThrow();
    // Nothing runs: this only has to compile or fail to.
    const compileOnly = () => {
      // @ts-expect-error a padding is not an object
      files.zip(other, { padding: { a: 1 } });
    };
    expect(compileOnly).toBeTypeOf("function");
  });
});

describe("SkipError", () => {
  it("is an error with a default message", () => {
    expect(new SkipError()).toMatchObject({ name: "SkipError", message: "Skipped" });
    expect(new SkipError("not wanted")).toBeInstanceOf(Error);
  });

  it("is told apart from another copy's by its brand", () => {
    const foreign = new Error("other copy");
    Object.defineProperty(foreign, Symbol.for("airflow.ts-sdk.SkipError"), { value: true });

    expect(isSkipError(new SkipError())).toBe(true);
    expect(isSkipError(foreign)).toBe(true);
    expect(isSkipError(new Error("plain"))).toBe(false);
  });
});

describe("the example of ts-sdk ADR-0004", () => {
  function declareExample() {
    const dag = new Dag("mapping_example", { schedule: "@daily", catchup: false });

    const measure = async ({ path, bucket }: { path: string; bucket: string }) =>
      path.length + bucket.length;
    const sizeIfLarge = async ({ path, min = 5 }: { path: string; min?: number }) =>
      path.length >= min ? path.length : undefined;
    const summarizeSizes = async ({ sizes }: { sizes: XComSequence<number> }) => {
      await sizes.length();
    };

    const files = dag.task("list_files", async (): Promise<string[]> => ["a.csv", "b.csv"]);
    const otherFiles = dag.task("list_other_files", async (): Promise<string[]> => ["c.csv"]);

    const measureFile = dag.task("measure_file", measure);
    const sizes = measureFile.partial({ bucket: "raw" }).expand({ path: files });

    const measureGrid = dag.task("measure_grid", measure);
    measureGrid.expand({ path: ["a.csv", "b.csv"], bucket: ["raw", "eu"] });

    const audit = dag.task("audit", async (_: { size: number }) => undefined);
    audit.expand({ size: sizes });

    const tag = dag.task("tag", async (_: { entry: [string, string] }) => undefined);
    tag.expand({ entry: { env: "prod", team: "data" } });

    dag.task("summarize", summarizeSizes, { sizes });

    const report = dag.task(
      "report",
      async (_: { sizes: XComSequence<number>; format: string }) => undefined,
    );
    report.partial({ sizes }).expand({ format: ["csv", "pdf"] });

    const measureKwargs = dag.task("measure_kwargs", measure);
    const fileArgs = files.map((path) => ({ path, bucket: "raw" }));
    measureKwargs.expandKwargs(fileArgs);

    const measureSome = dag.task("measure_some", measure);
    measureSome.partial({ bucket: "raw" }).expandKwargs([{ path: "a.csv" }, { path: "b.csv" }]);

    const sizeSome = dag.task("size_some", sizeIfLarge);
    sizeSome.expandKwargs([{ path: "a.csv" }, { path: "b.csv", min: 10 }]);

    const sizeLarge = dag.task("size_large", sizeIfLarge);
    const large = sizeLarge.expand({ path: files });
    dag.task("summarize_large", summarizeSizes, { sizes: large });

    const measureTrimmed = dag.task("measure_trimmed", measure);
    const trimmed = files.map((path) => path.trim());
    measureTrimmed.partial({ bucket: "raw" }).expand({ path: trimmed });

    const pair = dag.task("pair", async (_: { p: [string | null, number | null] }) => undefined);
    const padded = files.zip(sizes, { padding: null });
    pair.expand({ p: padded });

    const measureBoth = dag.task("measure_both", measure);
    const allFiles = files.concat(otherFiles);
    measureBoth.partial({ bucket: "raw" }).expand({ path: allFiles });

    const hasFiles = async ({ files: paths }: { files: string[] }) => paths.length > 0;
    const gate = dag.if("has_files", hasFiles, { files });
    gate.whenTrue(sizes);

    const cleaned = dag.task("cleanup", async () => {});
    sizes.before(cleaned);
    return dag;
  }

  it("compiles, and reads as a Dag whose mapped tasks are all recorded as mapped", () => {
    const dag = declareExample();

    finalizeDag(dag);

    expect([...getDagTaskMappings(dag).keys()]).toEqual([
      "measure_file",
      "measure_grid",
      "audit",
      "tag",
      "report",
      "measure_kwargs",
      "measure_some",
      "size_some",
      "size_large",
      "measure_trimmed",
      "pair",
      "measure_both",
    ]);
    const inputs = getDagTaskInputs(dag);
    expect(isMappedTaskRef(inputs.get("summarize")!["sizes"])).toBe(true);
    expect(isMappedTaskRef(inputs.get("summarize_large")!["sizes"])).toBe(true);
    expect(isMappedTaskRef(inputs.get("report")!["sizes"])).toBe(true);
    expect(getDagOrderEdges(dag)).toContainEqual({
      upstream: "has_files",
      downstream: "measure_file",
    });
  });
});
