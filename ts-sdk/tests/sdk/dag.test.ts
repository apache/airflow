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

import { existsSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, it, expect } from "vitest";
import {
  Dag,
  finalizeDag,
  getDagOrderEdges,
  getDagTaskGroups,
  getDagTaskInputs,
  getDagTaskRecords,
  Label,
  TRIGGER_RULES,
  WEIGHT_RULES,
  type TaskOptions,
  type TaskRef,
  type TriggerRule,
  type WeightRule,
} from "../../src/sdk/dag.js";
import { Bundle } from "../../src/sdk/bundle.js";
import { triggerDagRun } from "../../src/sdk/trigger-dag-run.js";
import { brandOperator, type Operator } from "../../src/sdk/operator.js";
import { untyped } from "../helpers/casts.js";

describe("Dag", () => {
  it("returns a frozen TaskRef with the Dag and task identity", () => {
    const dag = new Dag("example_dag");
    const ref = dag.task("my_task", async () => "hello");
    expect(ref).toEqual(expect.objectContaining({ dagId: "example_dag", taskId: "my_task" }));
    expect(Object.isFrozen(ref)).toBe(true);
  });

  it("chains upstream references into downstream task inputs", () => {
    const dag = new Dag("chained_dag");
    const extract = async () => ({ rows: 1 });
    const transform = async (_: { extracted: { rows: number } }) => undefined;
    const load = async (_: { transformed: undefined }) => undefined;

    const extracted = dag.task("extract", extract);
    const transformed = dag.task("transform", transform, { extracted });
    const loaded = dag.task("load", load, { transformed }, {});

    expect(extracted).toEqual(expect.objectContaining({ dagId: "chained_dag", taskId: "extract" }));
    expect(transformed).toEqual(
      expect.objectContaining({ dagId: "chained_dag", taskId: "transform" }),
    );
    expect(loaded).toEqual(expect.objectContaining({ dagId: "chained_dag", taskId: "load" }));

    const inputs = getDagTaskInputs(dag);
    expect(inputs.get("extract")).toEqual({});
    expect(inputs.get("transform")).toEqual({ extracted });
    expect(inputs.get("load")).toEqual({ transformed });
  });

  it("records a literal argument as a value rather than an edge", () => {
    const dag = new Dag("literal_dag");
    const extract = async () => 1;
    const transform = async (_: { extracted: number; regionCode: string; limits: number[] }) =>
      undefined;

    const extracted = dag.task("extract", extract);
    dag.task("transform", transform, { extracted, regionCode: "us", limits: [1, 2] });

    expect(getDagTaskInputs(dag).get("transform")).toEqual({
      extracted,
      regionCode: "us",
      limits: [1, 2],
    });
  });

  it("treats an unbranded look-alike reference as a literal, not an edge", () => {
    const dag = new Dag("lookalike_dag");
    const transform = async (_: { upstream: { dagId: string; taskId: string } }) => undefined;
    const lookalike = { dagId: "lookalike_dag", taskId: "ghost" };

    dag.task("transform", transform, { upstream: lookalike });

    expect(getDagTaskInputs(dag).get("transform")).toEqual({ upstream: lookalike });
  });

  it("accepts several named inputs for one task", () => {
    const dag = new Dag("fan_in_dag");
    const extract = async () => undefined;
    const other = async () => undefined;
    const transform = async (_: { extracted: undefined; otherTaskResult: undefined }) => undefined;

    const extracted = dag.task("extract", extract);
    const otherTaskResult = dag.task("other_task", other);
    dag.task("transform", transform, { extracted, otherTaskResult });

    expect(getDagTaskInputs(dag).get("transform")).toEqual({ extracted, otherTaskResult });
  });

  it("records frozen inputs that later mutation of the caller's object cannot change", () => {
    const dag = new Dag("example_dag");
    const extract = async () => undefined;
    const transform = async (_: { extracted: undefined }) => undefined;

    const extracted = dag.task("extract", extract);
    const inputs: Record<string, TaskRef> = { extracted };
    dag.task("transform", transform, inputs as { extracted: TaskRef });

    inputs.sneaky = extracted;
    const recorded = getDagTaskInputs(dag).get("transform")!;
    expect(recorded).toEqual({ extracted });
    expect(Object.isFrozen(recorded)).toBe(true);
  });

  it("rejects an input taken from another Dag", () => {
    const first = new Dag("first_dag");
    const second = new Dag("second_dag");
    const extracted = first.task("extract", async () => undefined);
    const transform = async (_: { extracted: TaskRef }) => undefined;

    expect(() => second.task("transform", transform, { extracted })).toThrowError(
      /Input "extracted" of task "transform" comes from Dag "first_dag", not "second_dag"/,
    );
  });

  it("rejects a reference from another Dag object carrying the same Dag ID", () => {
    const first = new Dag("same_id");
    const second = new Dag("same_id");
    first.task("extract", async () => undefined);
    const extracted = second.task("extract", async () => undefined);
    const transform = async (_: { extracted: TaskRef }) => undefined;

    expect(() => first.task("transform", transform, { extracted })).toThrowError(
      /Input "extracted" of task "transform" was not returned by this Dag's "extract"/,
    );
  });

  it("rejects a reference to a task this Dag never registered", () => {
    const first = new Dag("same_id");
    const second = new Dag("same_id");
    const ghost = second.task("ghost", async () => undefined);
    const transform = async (_: { ghost: TaskRef }) => undefined;

    expect(() => first.task("transform", transform, { ghost })).toThrowError(
      /Input "ghost" of task "transform" refers to unregistered task "ghost"/,
    );
  });

  it("rejects a reference buried inside a literal input", () => {
    // It would draw no edge, so the task would run without the upstream it was
    // given. TypeScript rejects it for a well-typed argument, which leaves the
    // `any`, the cast and the plain-JavaScript caller to this check.
    const dag = new Dag("nested_dag");
    const extract = async () => 1;
    const other = async () => 2;
    const fan = async (_: { sources: unknown }) => undefined;
    const sources = [dag.task("extract", extract), dag.task("other", other)];

    // @ts-expect-error exercising the runtime guard against an untyped caller.
    expect(() => dag.task("fan", fan, { sources })).toThrowError(
      /Input "sources" of task "fan" holds a reference to "extract" inside a literal value/,
    );
  });

  it("finds a reference nested several levels down, and survives a self-reference", () => {
    const dag = new Dag("deep_dag");
    const extract = async () => 1;
    const fan = async (_: { config: unknown }) => undefined;
    const config: Record<string, unknown> = {
      outer: { inner: [{ from: dag.task("extract", extract) }] },
    };
    config["self"] = config;

    // @ts-expect-error exercising the runtime guard against an untyped caller.
    expect(() => dag.task("fan", fan, { config })).toThrowError(
      /holds a reference to "extract" inside a literal value/,
    );
  });

  it("rejects an input keyed by a symbol", () => {
    const dag = new Dag("symbol_dag");
    const transform = async (_: { real: string }) => undefined;
    const inputs = { real: "ok", [Symbol("sneaky")]: "value" };

    expect(() => dag.task("transform", transform, inputs)).toThrowError(
      /Input "Symbol\(sneaky\)" of task "transform" is keyed by a symbol; an argument name is a string/,
    );
  });

  it.each([
    ["a bare value", 7],
    ["an array of values", [1, "us"]],
  ])("rejects %s where a task's inputs belong", (_label, inputs) => {
    const dag = new Dag("example_dag");
    const load = async ({ total }: { total: number }) => total;

    // @ts-expect-error exercising the runtime guard against an untyped caller.
    expect(() => dag.task("load", load, inputs)).toThrowError(
      /takes one object naming its inputs: dag.task\("load", load, { rows, region }\)/,
    );
  });

  it("rejects more arguments than a handler's inputs and options", () => {
    const dag = new Dag("example_dag");
    const transform = async ({ rows }: { rows: number }) => rows;

    // A positional call from plain JavaScript; TypeScript rejects it.
    expect(() =>
      untyped<{ task(...args: unknown[]): unknown }>(dag).task(
        "transform",
        transform,
        { rows: 1 },
        {},
        "us",
      ),
    ).toThrowError(
      /was given 3 arguments after its handler; it takes its inputs, then its options/,
    );
  });

  it("explains a reference called as the factory dag.task used to return", () => {
    const dag = new Dag("example_dag");
    const extract = dag.task("extract", async () => 1);

    // @ts-expect-error exercising the runtime guard against an untyped caller.
    expect(() => extract({})).toThrowError(
      /Task "extract" of Dag "example_dag" was called, but dag\.task\(\.\.\.\) already placed it/,
    );
  });

  it("rejects options given where the inputs of a task that takes none go", () => {
    const dag = new Dag("example_dag");

    expect(() =>
      // @ts-expect-error the form dag.task took before its inputs came first, which code packed
      // without tsc can still have.
      dag.task("extract", async () => 1, { retries: 2, retryDelay: 10 }),
    ).toThrowError(
      /takes no inputs but was given its options \(retries, retryDelay\) in their place/,
    );
    expect(dag.taskIds).toEqual([]);
  });

  it("rejects a bare reference where a task's inputs belong", () => {
    const dag = new Dag("example_dag");
    const extract = async (): Promise<{ rows: number }> => ({ rows: 1 });
    const load = async ({ totals }: { totals: { rows: number } }) => totals.rows;

    // @ts-expect-error exercising the runtime guard against an untyped caller.
    expect(() => dag.task("load", load, dag.task("extract", extract))).toThrowError(
      /takes one object naming its inputs/,
    );
  });

  it("leaves no task behind when its inputs are rejected, so its id can be declared again", () => {
    const first = new Dag("first_dag");
    const dag = new Dag("second_dag");
    const extracted = first.task("extract", async (): Promise<number> => 1);
    const load = async ({ rows }: { rows: number }) => rows;

    expect(() => dag.task("load", load, { rows: extracted })).toThrowError(
      /Input "rows" of task "load" comes from Dag "first_dag", not "second_dag"/,
    );
    expect(dag.taskIds).toEqual([]);

    dag.task("load", load, { rows: 1 });
    expect(dag.taskIds).toEqual(["load"]);
  });

  it("rejects a handler that declares more than one parameter", () => {
    const dag = new Dag("example_dag");

    expect(() =>
      // @ts-expect-error exercising the runtime guard against an untyped caller.
      dag.task("transform", (rows: number, region: string) => `${region}${rows}`),
    ).toThrowError(/declares 2 parameters; a handler takes one object of named arguments/);
  });

  it("calls a task declaring one object of named arguments with that object", async () => {
    const dag = new Dag("example_dag");
    const seen: unknown[] = [];
    const store = async ({ rows }: { rows: number }) => {
      seen.push(rows);
    };

    dag.task("store", store, { rows: 1 });
    const handler = new Bundle(dag).getTaskHandler("example_dag", "store")!;
    await (handler as (args: unknown) => Promise<unknown>)({ rows: 7 });

    expect(seen).toEqual([7]);
  });

  it("rejects a task added after the Dag was read", () => {
    const dag = new Dag("closed_dag");
    dag.task("extract", async () => undefined);
    finalizeDag(dag);

    expect(() => dag.task("late", async () => undefined)).toThrowError(
      /Task "late" cannot be added to Dag "closed_dag" after the Dag was read/,
    );
  });

  it("retains its spec and each task's handler and spec, copied and frozen", () => {
    const dagSpec = {};
    const taskSpec = {};
    const handler = async () => "hello";
    const dag = new Dag("example_dag", dagSpec);
    dag.task("my_task", handler, undefined, taskSpec);

    expect(dag.dagId).toBe("example_dag");
    expect(dag.spec).toEqual(dagSpec);
    expect(Object.isFrozen(dag.spec)).toBe(true);
    const record = getDagTaskRecords(dag).get("my_task");
    expect(record?.fn).toBe(handler);
    expect(record?.spec).toEqual(taskSpec);
    expect(Object.isFrozen(record!.spec)).toBe(true);
  });

  it("copies a spec deeply, so editing the array afterwards cannot change what ships", () => {
    // Nothing reads a spec until the Dag is packed, long after the author's
    // module has run, and `tags` is an array they still hold.
    const tags = ["etl"];
    const dag = new Dag("deep_spec_dag", { tags });

    tags.push("injected");

    expect(dag.spec.tags).toEqual(["etl"]);
    expect(Object.isFrozen(dag.spec.tags)).toBe(true);
  });

  it("copies a Date in a spec, so a setter afterwards cannot change what ships", () => {
    const startDate = new Date("2026-01-01T00:00:00Z");
    const dag = new Dag("dated_dag", { startDate });
    dag.task("extract", async () => undefined, undefined, { startDate });

    startDate.setFullYear(2030);

    expect(dag.spec.startDate?.toISOString()).toBe("2026-01-01T00:00:00.000Z");
    expect(getDagTaskRecords(dag).get("extract")?.spec.startDate?.toISOString()).toBe(
      "2026-01-01T00:00:00.000Z",
    );
  });

  it("rejects a spec value that is neither JSON nor a Date", () => {
    // @ts-expect-error exercising the runtime guard against an untyped caller.
    expect(() => new Dag("map_dag", { tags: [new Map()] })).toThrowError(
      /holds a Map, which cannot be recorded/,
    );
  });

  it("rejects a spec that refers back to itself", () => {
    const spec: Record<string, unknown> = {};
    spec["tags"] = spec;

    expect(() => new Dag("cyclic_dag", spec)).toThrowError(
      /The spec for Dag "cyclic_dag" refers back to itself/,
    );
  });

  it("accepts the generated Dag and task fields", () => {
    const dag = new Dag("specced_dag", { schedule: "@daily", tags: ["etl"], catchup: false });
    dag.task("extract", async () => undefined, undefined, { retries: 2, retryDelay: 30 });

    expect(dag.spec).toEqual({ schedule: "@daily", tags: ["etl"], catchup: false });
    expect(getDagTaskRecords(dag).get("extract")?.spec).toEqual({ retries: 2, retryDelay: 30 });
  });

  it.each([
    ["a misspelling", "scheduled"],
    // The generated fields are camelCase, so the schema's own spelling is a
    // typo here rather than a second accepted name.
    ["the raw schema key", "dag_display_name"],
    // Identity is positional, so it is not a spec field.
    ["the positional dag_id", "dagId"],
  ])("rejects %s in the Dag spec", (_label, key) => {
    expect(() => new Dag("example_dag", { [key]: "x" })).toThrowError(
      new RegExp(`Unknown option "${key}" in the spec for Dag "example_dag"`),
    );
  });

  it.each([
    ["a misspelling", "retry"],
    ["the raw schema key", "retry_delay"],
  ])("rejects %s in the task spec", (_label, key) => {
    const dag = new Dag("example_dag");
    expect(() =>
      dag.task("transform", async () => undefined, undefined, { [key]: 1 }),
    ).toThrowError(
      new RegExp(`Unknown option "${key}" in the spec for Dag "example_dag" task "transform"`),
    );
    expect(dag.taskIds).toEqual([]);
  });

  it.each(["", " "])("rejects the blank queue %j in the Dag spec", (queue) => {
    expect(() => new Dag("example_dag", { queue })).toThrowError(
      'queue in the spec for Dag "example_dag" must not be blank',
    );
  });

  it.each(["", " "])("rejects the blank queue %j in the task spec", (queue) => {
    const dag = new Dag("example_dag", { queue: "typescript" });
    expect(() => dag.task("transform", async () => undefined, undefined, { queue })).toThrowError(
      'queue in the spec for Dag "example_dag" task "transform" must not be blank',
    );
    expect(dag.taskIds).toEqual([]);
  });

  it.each(["all_sucess", "ALL_SUCCESS", ""])(
    "rejects the unknown trigger rule %j",
    (triggerRule) => {
      const dag = new Dag("example_dag");
      expect(() =>
        // @ts-expect-error exercising the runtime guard against an untyped caller.
        dag.task("transform", async () => undefined, undefined, { triggerRule }),
      ).toThrowError(
        `triggerRule in the spec for Dag "example_dag" task "transform" is ${JSON.stringify(triggerRule)}; ` +
          "use one of all_success,",
      );
      expect(dag.taskIds).toEqual([]);
    },
  );

  it.each(["upwards", "Upstream", "", "my_plugin.strategies.DecreasingPriorityStrategy"])(
    "rejects the unknown weight rule %j",
    (weightRule) => {
      const dag = new Dag("example_dag");
      expect(() =>
        // @ts-expect-error exercising the runtime guard against an untyped caller.
        dag.task("transform", async () => undefined, undefined, { weightRule }),
      ).toThrowError(
        `weightRule in the spec for Dag "example_dag" task "transform" is ${JSON.stringify(weightRule)}; ` +
          "use one of downstream, upstream, absolute",
      );
      expect(dag.taskIds).toEqual([]);
    },
  );

  it("accepts every trigger rule and weight rule", () => {
    const dag = new Dag("example_dag");
    for (const triggerRule of TRIGGER_RULES)
      dag.task(`t_${triggerRule}`, async () => undefined, undefined, {
        triggerRule: triggerRule as TriggerRule,
      });
    for (const weightRule of WEIGHT_RULES)
      dag.task(`w_${weightRule}`, async () => undefined, undefined, {
        weightRule: weightRule as WeightRule,
      });
    expect(dag.taskIds).toHaveLength(TRIGGER_RULES.size + WEIGHT_RULES.size);
  });

  const coreDir = join(dirname(fileURLToPath(import.meta.url)), "../../../airflow-core");

  // Skipped outside the monorepo, such as in an extracted source release.
  it.skipIf(!existsSync(coreDir)).each([
    ["trigger_rule.py", TRIGGER_RULES],
    ["weight_rule.py", WEIGHT_RULES],
  ])("matches the values of Airflow's %s", (file, rules) => {
    const source = readFileSync(join(coreDir, "src/airflow/task", file), "utf8");
    const values = [...source.matchAll(/^ {4}[A-Z_]+ = "([a-z_]+)"$/gm)].map((match) => match[1]);
    expect(new Set(values)).toEqual(rules);
  });

  it.each([
    ["null", null],
    ["an array", []],
    ["a non-plain object", new Date()],
  ])("rejects a Dag spec that is not an options object: %s", (_label, spec) => {
    // @ts-expect-error exercising the runtime guard against an untyped caller.
    expect(() => new Dag("example_dag", spec)).toThrowError(
      /spec for Dag "example_dag" must be an object/,
    );
  });

  it.each([
    ["null", null],
    ["an array", []],
    ["a non-plain object", new Date()],
  ])("rejects a task spec that is not an options object: %s", (_label, spec) => {
    const dag = new Dag("example_dag");
    expect(() =>
      // @ts-expect-error exercising the runtime guard against an untyped caller.
      dag.task("transform", async () => undefined, undefined, spec),
    ).toThrowError(/spec for Dag "example_dag" task "transform" must be an object/);
    expect(dag.taskIds).toEqual([]);
  });

  describe("an omitted task id", () => {
    it("takes the handler's function name", () => {
      const dag = new Dag("named_dag");
      dag.task(async function extract() {});

      expect(dag.taskIds).toEqual(["extract"]);
    });

    it("takes the name of a handler declared elsewhere", () => {
      async function transform() {}
      const dag = new Dag("named_dag");
      dag.task(transform);

      expect(dag.taskIds).toEqual(["transform"]);
    });

    it("still accepts a spec after the inputs", () => {
      const dag = new Dag("named_dag");
      dag.task(async function extract() {}, undefined, { retries: 2 });

      expect(getDagTaskRecords(dag).get("extract")?.spec).toEqual({ retries: 2 });
    });

    it("is taken from the spec when one names the task", () => {
      const dag = new Dag("specced_id_dag");
      dag.task(async function extract() {}, undefined, { taskId: "extract_rows" });

      expect(dag.taskIds).toEqual(["extract_rows"]);
    });

    it("prefers the positional id over the handler name", () => {
      const dag = new Dag("positional_dag");
      dag.task("extract_rows", async function extract() {});

      expect(dag.taskIds).toEqual(["extract_rows"]);
    });

    it("rejects a positional id and a spec id together", () => {
      // The positional one used to win and the spec's was dropped in silence.
      const dag = new Dag("two_ids_dag");

      expect(() =>
        dag.task("extract_rows", async function extract() {}, undefined, { taskId: "from_spec" }),
      ).toThrowError(
        /Task "extract_rows" of Dag "two_ids_dag" also carries taskId "from_spec" in its spec/,
      );
      expect(dag.taskIds).toEqual([]);
    });

    it("fails for an anonymous handler, naming the two ways to give it an id", () => {
      const dag = new Dag("anonymous_dag");

      expect(() => dag.task(async () => 42)).toThrowError(
        /A task of Dag "anonymous_dag" has no id: its handler has no name/,
      );
      expect(dag.taskIds).toEqual([]);
    });

    it.each([
      ["dag.if", (dag: Dag) => dag.if(async () => true)],
      ["dag.switch", (dag: Dag) => dag.switch(async () => dag.task("a", async () => 1))],
      ['taskGroup("g").task', (dag: Dag) => dag.taskGroup("g").task(async () => 1)],
      ['taskGroup("g").if', (dag: Dag) => dag.taskGroup("g").if(async () => true)],
      ["dag.setup", (dag: Dag) => dag.setup(async () => 1)],
      ["dag.teardown", (dag: Dag) => dag.teardown(async () => 1)],
      ['taskGroup("g").setup', (dag: Dag) => dag.taskGroup("g").setup(async () => 1)],
      ['taskGroup("g").teardown', (dag: Dag) => dag.taskGroup("g").teardown(async () => 1)],
    ])("names %s in the hint for an anonymous handler", (method, declare) => {
      const dag = new Dag("anonymous_dag");

      expect(() => declare(dag)).toThrowError(`Pass an id — ${method}("my_task", handler)`);
    });

    it("points at the bundler when a handler's name was minified away", () => {
      const dag = new Dag("minified_dag");
      // What a bundle built by something other than airflow-ts-pack can hold:
      // the function is real, but the bundler took its name.
      const minified = Object.defineProperty(async () => 42, "name", { value: "" });

      expect(() => dag.task(minified)).toThrowError(
        /A bundler that drops function names also lands here/,
      );
    });

    it("rejects a handler name Airflow would not accept as an id", () => {
      const dag = new Dag("bound_dag");
      async function extract({ rows }: { rows: number }) {
        return rows;
      }

      // `bind` names the result "bound extract", which has a space in it.
      expect(() => dag.task(extract.bind(null), { rows: 1 })).toThrowError(
        /would take the id "bound extract" from its handler's name, which Airflow does not accept/,
      );
    });

    it("rejects a non-function where a handler belongs", () => {
      const dag = new Dag("bad_handler_dag");

      // @ts-expect-error exercising the runtime guard against an untyped caller.
      expect(() => dag.task("x", 42)).toThrowError(
        /handler for Dag "bad_handler_dag" task "x" must be a function/,
      );
    });
  });

  describe("order-only edges", () => {
    /** A Dag whose tasks are all placed, ready for edges to be drawn on it. */
    function placedDag(dagId: string, ...taskIds: string[]) {
      const dag = new Dag(dagId);
      const refs = Object.fromEntries(
        taskIds.map((taskId) => [taskId, dag.task(taskId, async () => undefined)]),
      );
      return { dag, refs };
    }

    it("reports a cycle through a task input and an order edge", () => {
      const dag = new Dag("etl");
      const extract = dag.task("extract", async () => 1);
      const load = dag.task("load", async ({ rows }: { rows: number }) => rows, { rows: extract });
      load.before(extract);

      expect(() => finalizeDag(dag)).toThrowError(
        'Dag "etl" contains a dependency cycle: "extract" -> "load" -> "extract"',
      );
    });

    it("reports a cycle through a task group even after an unrelated task", () => {
      const { dag, refs } = placedDag("etl", "start", "publish");
      const group = dag.taskGroup("staging");
      group.task("load", async () => undefined);
      refs.start!.before(refs.publish!);
      refs.publish!.before(group);
      group.before(refs.publish!);

      expect(() => finalizeDag(dag)).toThrowError('"publish" -> "staging.load" -> "publish"');
    });

    it("allows two paths to the same downstream task", () => {
      const { dag, refs } = placedDag("etl", "start", "a", "b", "end");
      refs.start!.before(refs.a!, refs.b!);
      refs.end!.after(refs.a!, refs.b!);

      expect(() => finalizeDag(dag)).not.toThrow();
    });

    it("draws an edge with before, from the receiver to the argument", () => {
      const { dag, refs } = placedDag("d", "load", "cleanup");

      refs.load!.before(refs.cleanup!);

      expect(getDagOrderEdges(dag)).toEqual([{ upstream: "load", downstream: "cleanup" }]);
    });

    it("draws an edge with after, from the argument to the receiver", () => {
      const { dag, refs } = placedDag("d", "load", "cleanup");

      refs.cleanup!.after(refs.load!);

      expect(getDagOrderEdges(dag)).toEqual([{ upstream: "load", downstream: "cleanup" }]);
    });

    it("fans out from one before call", () => {
      const { dag, refs } = placedDag("d", "load", "cleanup", "notify");

      refs.load!.before(refs.cleanup!, refs.notify!);

      expect(getDagOrderEdges(dag)).toEqual([
        { upstream: "load", downstream: "cleanup" },
        { upstream: "load", downstream: "notify" },
      ]);
    });

    it("fans in from one after call", () => {
      const { dag, refs } = placedDag("d", "load", "transform", "cleanup");

      refs.cleanup!.after(refs.load!, refs.transform!);

      expect(getDagOrderEdges(dag)).toEqual([
        { upstream: "load", downstream: "cleanup" },
        { upstream: "transform", downstream: "cleanup" },
      ]);
    });

    it("labels each edge of a fan-out from its own endpoint", () => {
      const { dag, refs } = placedDag("d", "check", "process", "notify");

      refs.check!.before(
        Label.of("rows found").on(refs.process!),
        Label.of("no rows").on(refs.notify!),
      );
      refs.notify!.after(Label.of("after processing").on(refs.process!));

      expect(getDagOrderEdges(dag)).toEqual([
        { upstream: "check", downstream: "process", label: "rows found" },
        { upstream: "check", downstream: "notify", label: "no rows" },
        { upstream: "process", downstream: "notify", label: "after processing" },
      ]);
    });

    it("puts one label on the edge to or from each node it is on", () => {
      const { dag, refs } = placedDag("d", "load", "report_empty", "notify", "audit");
      const staging = dag.taskGroup("staging");
      staging.task("stage", async () => undefined);

      refs.load!.before(Label.of("forks").on(refs.report_empty!, staging));
      refs.audit!.after(Label.of("done").on(refs.report_empty!, refs.notify!));

      expect(getDagOrderEdges(dag)).toEqual([
        { upstream: "load", downstream: "report_empty", label: "forks" },
        { upstream: "load", downstream: "staging", label: "forks" },
        { upstream: "report_empty", downstream: "audit", label: "done" },
        { upstream: "notify", downstream: "audit", label: "done" },
      ]);
    });

    it("gives a labelled node that is labelled again the outer label", () => {
      const { dag, refs } = placedDag("d", "left", "middle", "right", "join");

      refs.join!.after(
        Label.of("done").on(
          Label.of("inner").on(refs.left!),
          Label.of("inner").on(refs.middle!, refs.right!),
        ),
      );

      expect(getDagOrderEdges(dag)).toEqual([
        { upstream: "left", downstream: "join", label: "done" },
        { upstream: "middle", downstream: "join", label: "done" },
        { upstream: "right", downstream: "join", label: "done" },
      ]);
    });

    it("replaces a label on a redrawn edge, and keeps it on an unlabelled redraw", () => {
      const { dag, refs } = placedDag("d", "load", "cleanup");

      refs.load!.before(Label.of("first").on(refs.cleanup!));
      refs.load!.before(Label.of("second").on(refs.cleanup!));
      refs.cleanup!.after(refs.load!);

      expect(getDagOrderEdges(dag)).toEqual([
        { upstream: "load", downstream: "cleanup", label: "second" },
      ]);
    });

    it("leaves the label out of an unlabelled edge", () => {
      const { dag, refs } = placedDag("d", "load", "cleanup");

      refs.load!.before(refs.cleanup!);

      expect(getDagOrderEdges(dag)).toStrictEqual([{ upstream: "load", downstream: "cleanup" }]);
    });

    it.each(["before", "after"] as const)("rejects %s() called on a label", (verb) => {
      const { refs } = placedDag("d", "load", "audit", "cleanup");

      expect(() => Label.of("rows").on(refs.load!)[verb](refs.cleanup!)).toThrowError(
        `Label.of("rows") on "load" of Dag "d" labels edges, ` +
          `so pass it to before() or after() rather than calling ${verb}() on it`,
      );
      expect(() => Label.of("rows").on(refs.load!, refs.audit!)[verb](refs.cleanup!)).toThrowError(
        `Label.of("rows") on "load", "audit" of Dag "d" labels edges, ` +
          `so pass it to before() or after() rather than calling ${verb}() on it`,
      );
    });

    it("rejects a label on nodes of two Dags", () => {
      const { refs } = placedDag("d", "load");
      const other = placedDag("e", "cleanup").refs;

      expect(() => Label.of("rows").on(refs.load!, other.cleanup!)).toThrowError(
        'Label.of("rows").on() takes nodes of one Dag, but "load" is in Dag "d" and "cleanup" ' +
          'is in Dag "e"',
      );
    });

    it("draws none of a label's edges when one of them cannot be drawn", () => {
      const { dag, refs } = placedDag("d", "load", "cleanup");

      expect(() => refs.load!.before(Label.of("rows").on(refs.cleanup!, refs.load!))).toThrowError(
        /cannot draw an edge from node "load" of Dag "d" to itself/,
      );
      expect(getDagOrderEdges(dag)).toEqual([]);
    });

    it.each([
      ["undefined", undefined],
      ["an object", { dagId: "d", taskId: "load" }],
    ])("rejects a label on %s", (described, node) => {
      const { refs } = placedDag("d", "load");
      const expected = `Label.of("rows").on() takes a task or task group reference, not ${described}`;

      // @ts-expect-error exercising the runtime guard against an untyped caller.
      expect(() => Label.of("rows").on(node)).toThrowError(expected);
      // @ts-expect-error exercising the runtime guard against an untyped caller.
      expect(() => Label.of("rows").on(refs.load!, node)).toThrowError(expected);
    });

    it("rejects a label on no node", () => {
      // @ts-expect-error on() needs a node, but plain JavaScript can call on() with no node.
      expect(() => Label.of("rows").on()).toThrowError(
        'Label.of("rows").on() takes a task or task group reference, not undefined',
      );
    });

    it.each([
      ["an empty string", ""],
      ["a blank string", " \t\n"],
    ])("rejects %s as a label", (described, text) => {
      expect(() => Label.of(text)).toThrowError(
        `Label.of() takes the text to put on the edge, not ${described}`,
      );
    });

    it("rejects an empty label made with new, which plain JavaScript can call", () => {
      // @ts-expect-error the constructor is private, so TypeScript code must use Label.of.
      expect(() => new Label("")).toThrowError(
        "Label.of() takes the text to put on the edge, not an empty string",
      );
    });

    it("rejects a label given as a task input", () => {
      const dag = new Dag("d");
      const extracted = dag.task("extract", async () => undefined);
      const load = async (_: { rows: unknown }) => undefined;

      expect(() =>
        // @ts-expect-error exercising the runtime guard against an untyped caller.
        dag.task("load", load, { rows: Label.of("rows").on(extracted) }),
      ).toThrowError(
        'Input "rows" of task "load" was given Label.of(...).on(...), which only goes into ' +
          "before() or after(); pass the reference itself",
      );
    });

    it.each([
      ["the task", false],
      ["a group and then the task", true],
    ])("rejects a label on %s nested in a literal task input", (_label, withGroup) => {
      const dag = new Dag("d");
      const extracted = dag.task("extract", async () => undefined);
      const staging = dag.taskGroup("staging");
      const load = async (_: { rows: unknown }) => undefined;
      const labelled = withGroup
        ? Label.of("rows").on(staging, extracted)
        : Label.of("rows").on(extracted);

      // @ts-expect-error exercising the runtime guard against an untyped caller.
      expect(() => dag.task("load", load, { rows: [labelled] })).toThrowError(
        /Input "rows" of task "load" holds a reference to "extract" inside a literal value/,
      );
    });

    it("rejects a label given as a decider input", () => {
      const dag = new Dag("d");
      const extracted = dag.task("extract", async () => undefined);

      expect(() =>
        dag.if(
          async (_: { rows: unknown }) => true,
          // untyped() rather than @ts-expect-error, so the rest of the call stays type checked.
          { rows: untyped<TaskRef>(Label.of("rows").on(extracted)) },
          { taskId: "has_rows" },
        ),
      ).toThrowError('Input "rows" of task "has_rows" was given Label.of(...).on(...)');
    });

    it("rejects a label given as a decider input after a positional id", () => {
      const dag = new Dag("d");
      const extracted = dag.task("extract", async () => undefined);

      expect(() =>
        dag.if(
          "has_rows",
          async (_: { rows: unknown }) => true,
          // untyped() rather than @ts-expect-error, so the rest of the call stays type checked.
          { rows: untyped<TaskRef>(Label.of("rows").on(extracted)) },
        ),
      ).toThrowError('Input "rows" of task "has_rows" was given Label.of(...).on(...)');
    });

    it("rejects a label that is not a string", () => {
      // @ts-expect-error exercising the runtime guard against an untyped caller.
      expect(() => Label.of(42)).toThrowError(
        "Label.of() takes a string to name the edge with, not the number 42",
      );
    });

    it("rejects a label from another copy of the SDK", () => {
      const { refs } = placedDag("d", "load", "cleanup");
      const foreign = { dagId: "d", before: () => foreign, after: () => foreign };
      Object.defineProperty(foreign, Symbol.for("airflow.ts-sdk.LabelledNode"), { value: true });

      expect(() => refs.load!.before(foreign)).toThrowError(
        /before\(\) on Dag "d" was given Label\.of\(\.\.\.\)\.on\(\.\.\.\), which comes from a different copy/,
      );
    });

    it.each([
      ["before", (a: TaskRef, b: TaskRef) => a.before(b)],
      ["after", (a: TaskRef, b: TaskRef) => b.after(a)],
    ])("returns the receiver from %s, not the arguments", (_verb, draw) => {
      const { refs } = placedDag("d", "load", "cleanup");

      // A fan-out has no single "next" reference, so chaining continues from
      // the same task rather than from what was just pointed at.
      expect(draw(refs.load!, refs.cleanup!)).toBe(_verb === "before" ? refs.load : refs.cleanup);
    });

    it("records an edge once however many times it is drawn", () => {
      const { dag, refs } = placedDag("d", "load", "cleanup");

      refs.load!.before(refs.cleanup!);
      refs.load!.before(refs.cleanup!);
      refs.cleanup!.after(refs.load!);

      expect(getDagOrderEdges(dag)).toEqual([{ upstream: "load", downstream: "cleanup" }]);
    });

    it("rejects an edge from a task to itself", () => {
      const { refs } = placedDag("d", "a");

      expect(() => refs.a!.before(refs.a!)).toThrowError(
        /before\(\) cannot draw an edge from node "a" of Dag "d" to itself/,
      );
      expect(() => refs.a!.after(refs.a!)).toThrowError(
        /after\(\) cannot draw an edge from node "a" of Dag "d" to itself/,
      );
    });

    it("keeps the two directions apart", () => {
      const { dag, refs } = placedDag("d", "a", "b");

      refs.a!.before(refs.b!);
      refs.b!.before(refs.a!);

      // Two distinct edges, both recorded: rejecting the cycle they form is a
      // Dag-level concern, not an edge-level one.
      expect(getDagOrderEdges(dag)).toEqual([
        { upstream: "a", downstream: "b" },
        { upstream: "b", downstream: "a" },
      ]);
    });

    it("leaves a frozen edge that a caller cannot rewrite", () => {
      const { dag, refs } = placedDag("d", "load", "cleanup");
      refs.load!.before(refs.cleanup!);

      expect(Object.isFrozen(getDagOrderEdges(dag)[0])).toBe(true);
    });

    it("carries no value, so it records no input", () => {
      const { dag, refs } = placedDag("d", "load", "cleanup");

      refs.load!.before(refs.cleanup!);

      expect(getDagTaskInputs(dag).get("cleanup")).toEqual({});
    });

    it.each([
      ["before", (ref: TaskRef, other: TaskRef) => ref.before(other)],
      ["after", (ref: TaskRef, other: TaskRef) => ref.after(other)],
    ])("rejects a %s edge to a task of another Dag", (verb, draw) => {
      const { refs: here } = placedDag("here", "load");
      const { refs: there } = placedDag("there", "cleanup");

      expect(() => draw(here.load!, there.cleanup!)).toThrowError(
        new RegExp(`${verb}\\(\\) cannot reach Dag "there" node "cleanup" from Dag "here"`),
      );
    });

    it("rejects a reference from another Dag object carrying the same Dag ID", () => {
      const { refs: first } = placedDag("same_id", "load");
      const { refs: second } = placedDag("same_id", "cleanup");

      expect(() => first.load!.before(second.cleanup!)).toThrowError(
        /before\(\) was given a reference to "cleanup" that this Dag did not hand out/,
      );
    });

    it.each([
      ["a plain object", { dagId: "d", taskId: "cleanup" }],
      ["a string", "cleanup"],
      ["null", null],
    ])("rejects %s where a reference belongs", (_label, value) => {
      const { refs } = placedDag("d", "load");

      // @ts-expect-error exercising the runtime guard against an untyped caller.
      expect(() => refs.load!.before(value)).toThrowError(
        /before\(\) on Dag "d" takes tasks and task groups this Dag handed out/,
      );
    });

    it("records nothing when an edge is rejected", () => {
      const { dag, refs } = placedDag("d", "load");

      // @ts-expect-error exercising the runtime guard against an untyped caller.
      expect(() => refs.load!.before("cleanup")).toThrow();
      expect(getDagOrderEdges(dag)).toEqual([]);
    });

    it("rejects an edge drawn after the Dag was read", () => {
      const { dag, refs } = placedDag("d", "load", "cleanup");
      finalizeDag(dag);

      expect(() => refs.load!.before(refs.cleanup!)).toThrowError(
        /An edge was drawn on Dag "d" after the Dag was read/,
      );
    });

    it("has no edges before any are drawn", () => {
      const { dag } = placedDag("d", "load");
      expect(getDagOrderEdges(dag)).toEqual([]);
    });
  });

  describe("task groups", () => {
    it("prefixes the id of every task declared in it", () => {
      const dag = new Dag("grouped");
      const staging = dag.taskGroup("staging");
      staging.task("stage_rows", async () => undefined);

      expect(dag.taskIds).toEqual(["staging.stage_rows"]);
    });

    it("prefixes a task id defaulted from the handler name", () => {
      const dag = new Dag("grouped");
      dag.taskGroup("staging").task(async function stageRows() {});

      expect(dag.taskIds).toEqual(["staging.stageRows"]);
    });

    it("nests, joining every enclosing group's id", () => {
      const dag = new Dag("grouped");
      const outer = dag.taskGroup("outer");
      const inner = outer.taskGroup("inner");
      inner.task("deep", async () => undefined);

      expect(dag.taskIds).toEqual(["outer.inner.deep"]);
      expect(inner.groupId).toBe("outer.inner");
    });

    it("carries the Dag's own identity", () => {
      const dag = new Dag("grouped");
      expect(dag.taskGroup("staging").dagId).toBe("grouped");
    });

    it("records the tree, so nested groups serialize as one", () => {
      const dag = new Dag("grouped");
      const outer = dag.taskGroup("outer");
      outer.task("first", async () => undefined);
      const inner = outer.taskGroup("inner");
      inner.task("second", async () => undefined);

      expect([...getDagTaskGroups(dag).values()]).toEqual([
        {
          groupId: "outer",
          prefixGroupId: true,
          taskIds: ["outer.first"],
          childGroupIds: ["outer.inner"],
        },
        {
          groupId: "outer.inner",
          parentGroupId: "outer",
          prefixGroupId: true,
          taskIds: ["outer.inner.second"],
          childGroupIds: [],
        },
      ]);
    });

    it("lets the same handler name be reused across groups", () => {
      const dag = new Dag("grouped");
      dag.taskGroup("north").task(async function extract() {});
      dag.taskGroup("south").task(async function extract() {});

      expect(dag.taskIds).toEqual(["north.extract", "south.extract"]);
    });

    it("lets a task in a group be wired to one outside it", () => {
      const dag = new Dag("grouped");
      const extracted = dag.task("extract", async () => 1);
      const staged = dag
        .taskGroup("staging")
        .task("stage", async (_: { extracted: number }) => undefined, { extracted });

      expect(staged.taskId).toBe("staging.stage");
      expect(getDagTaskInputs(dag).get("staging.stage")).toEqual({ extracted });
    });

    describe("as an edge endpoint", () => {
      it("orders a whole group before a task", () => {
        const dag = new Dag("grouped");
        const staging = dag.taskGroup("staging");
        staging.task("stage", async () => undefined);
        const loaded = dag.task("load", async () => undefined);

        staging.before(loaded);

        expect(getDagOrderEdges(dag)).toEqual([{ upstream: "staging", downstream: "load" }]);
      });

      it("orders a task before a whole group", () => {
        const dag = new Dag("grouped");
        const extracted = dag.task("extract", async () => undefined);
        const staging = dag.taskGroup("staging");
        staging.task("stage", async () => undefined);

        extracted.before(staging);

        expect(getDagOrderEdges(dag)).toEqual([{ upstream: "extract", downstream: "staging" }]);
      });

      it("orders one group against another", () => {
        const dag = new Dag("grouped");
        const first = dag.taskGroup("first");
        first.task("a", async () => undefined);
        const second = dag.taskGroup("second");
        second.task("b", async () => undefined);

        second.after(first);

        expect(getDagOrderEdges(dag)).toEqual([{ upstream: "first", downstream: "second" }]);
      });

      it("returns its own receiver, as a task does", () => {
        const dag = new Dag("grouped");
        const staging = dag.taskGroup("staging");
        staging.task("stage", async () => undefined);
        const loaded = dag.task("load", async () => undefined);

        expect(staging.before(loaded)).toBe(staging);
      });

      it("rejects an edge between a group and a node inside it", () => {
        const dag = new Dag("grouped");
        const staging = dag.taskGroup("staging");
        const staged = staging.task("stage", async () => undefined);
        const checks = staging.taskGroup("checks");
        const nulls = checks.task("nulls", async () => undefined);

        expect(() => staging.before(staged)).toThrowError(
          'before() cannot draw an edge between task group "staging" of Dag "grouped" and ' +
            '"staging.stage" inside it',
        );
        expect(() => staged.before(staging)).toThrowError(
          /before\(\) cannot draw an edge between task group "staging" .* "staging.stage"/,
        );
        expect(() => staging.after(checks)).toThrowError(
          /after\(\) cannot draw an edge between task group "staging" .* "staging.checks"/,
        );
        expect(() => nulls.after(staging)).toThrowError(
          /after\(\) cannot draw an edge between task group "staging" .* "staging.checks.nulls"/,
        );
        expect(getDagOrderEdges(dag)).toEqual([]);
      });

      it("rejects a group from another Dag object with the same ID", () => {
        const first = new Dag("same_id");
        const second = new Dag("same_id");
        const loaded = first.task("load", async () => undefined);
        const foreign = second.taskGroup("staging");

        expect(() => loaded.before(foreign)).toThrowError(
          /before\(\) was given a reference to "staging" that this Dag did not hand out/,
        );
      });

      it("rejects a foreign group even when this Dag has one of the same ID", () => {
        // Matching on the ID alone used to accept it, and the edge was then
        // drawn at this Dag's own group of that name.
        const first = new Dag("same_id");
        const second = new Dag("same_id");
        first.taskGroup("staging").task("stage", async () => undefined);
        const loaded = first.task("load", async () => undefined);
        const foreign = second.taskGroup("staging");

        expect(() => loaded.before(foreign)).toThrowError(
          /before\(\) was given a reference to "staging" that this Dag did not hand out/,
        );
        expect(getDagOrderEdges(first)).toEqual([]);
      });
    });

    it.each([
      ["an empty ID", ""],
      ["a non-string ID", 42],
    ])("rejects %s", (_label, groupId) => {
      const dag = new Dag("grouped");
      expect(() => dag.taskGroup(groupId as string)).toThrowError(
        /A task group of Dag "grouped" must have a non-empty ID/,
      );
    });

    it("rejects a group ID holding the separator, which nesting is for", () => {
      const dag = new Dag("grouped");
      expect(() => dag.taskGroup("outer.inner")).toThrowError(
        /Task group ID "outer.inner" of Dag "grouped" cannot contain "\."; nest groups with taskGroup/,
      );
    });

    it.each([
      [
        "a task and a group",
        (dag: Dag) => [() => dag.task("x", async () => undefined), () => dag.taskGroup("x")],
      ],
      [
        "a group and a task",
        (dag: Dag) => [() => dag.taskGroup("x"), () => dag.task("x", async () => undefined)],
      ],
      ["two groups", (dag: Dag) => [() => dag.taskGroup("x"), () => dag.taskGroup("x")]],
    ])(
      "rejects %s sharing one ID, since a serialized Dag addresses both by it",
      (_label, build) => {
        const dag = new Dag("grouped");
        const [first, second] = build(dag);

        first!();
        expect(() => second!()).toThrowError(/"x" is already registered for Dag "grouped"/);
      },
    );

    it.each(["upstream_join_id", "downstream_join_id"])(
      "rejects a task or group taking the %s of its group",
      (joinId) => {
        const dag = new Dag("grouped");
        const staging = dag.taskGroup("staging");

        expect(() => staging.task(joinId, async () => undefined)).toThrowError(
          `Task "staging.${joinId}" of Dag "grouped" takes the ID of a join node of task group ` +
            '"staging"; pick another ID',
        );
        expect(() => staging.taskGroup(joinId)).toThrowError(
          `Task group "staging.${joinId}" of Dag "grouped" takes the ID of a join node`,
        );
      },
    );

    it("allows the same group ID under different parents", () => {
      const dag = new Dag("grouped");
      dag
        .taskGroup("north")
        .taskGroup("shared")
        .task("t", async () => undefined);
      dag
        .taskGroup("south")
        .taskGroup("shared")
        .task("t", async () => undefined);

      expect(dag.taskIds).toEqual(["north.shared.t", "south.shared.t"]);
    });

    describe("with prefixGroupId off", () => {
      it("keeps the ids declared in it as written", () => {
        const dag = new Dag("grouped");
        const checks = dag.taskGroup("checks", { prefixGroupId: false });
        checks.task("nulls", async () => undefined);
        const inner = checks.taskGroup("inner");

        expect(dag.taskIds).toEqual(["nulls"]);
        expect(checks.groupId).toBe("checks");
        expect(inner.groupId).toBe("inner");
        expect(getDagTaskGroups(dag).get("checks")?.prefixGroupId).toBe(false);
      });

      it("lets a nested group prefix again, as Python does", () => {
        const dag = new Dag("grouped");
        const inner = dag.taskGroup("outer", { prefixGroupId: false }).taskGroup("inner");
        inner.task("t", async () => undefined);

        expect(inner.groupId).toBe("inner");
        expect(dag.taskIds).toEqual(["inner.t"]);
      });

      it("still takes its own place under a prefixing parent", () => {
        const dag = new Dag("grouped");
        const inner = dag.taskGroup("outer").taskGroup("inner", { prefixGroupId: false });
        inner.task("t", async () => undefined);

        expect(inner.groupId).toBe("outer.inner");
        expect(dag.taskIds).toEqual(["t"]);
      });

      it("rejects an id that clashes with one outside the group", () => {
        const dag = new Dag("grouped");
        dag.task("nulls", async () => undefined);
        const checks = dag.taskGroup("checks", { prefixGroupId: false });

        expect(() => checks.task("nulls", async () => undefined)).toThrowError(
          /Task "nulls" is already registered for Dag "grouped"/,
        );
      });
    });

    it.each([
      [
        "an unknown option",
        { prefix: false },
        /Unknown option "prefix" for Dag "grouped" task group "checks"/,
      ],
      [
        "a prefixGroupId that is not a boolean",
        { prefixGroupId: "no" },
        /prefixGroupId for Dag "grouped" task group "checks" must be a boolean/,
      ],
      [
        "a groupDisplayName that is not a string",
        { groupDisplayName: 7 },
        /groupDisplayName for Dag "grouped" task group "checks" must be a string/,
      ],
      [
        "a uiColor that is not a string",
        { uiColor: null },
        /uiColor for Dag "grouped" task group "checks" must be a string/,
      ],
      [
        "options that are not an object",
        7,
        /options for Dag "grouped" task group "checks" must be an object/,
      ],
    ])("rejects %s", (_label, options, expected) => {
      const dag = new Dag("grouped");

      // @ts-expect-error exercising the runtime guard against an untyped caller.
      expect(() => dag.taskGroup("checks", options)).toThrowError(expected);
      expect(getDagTaskGroups(dag).size).toBe(0);
    });

    it("records the options it was declared with, as given", () => {
      const dag = new Dag("grouped");
      dag.taskGroup("transform", {
        groupDisplayName: "Transform",
        tooltip: "cleans the rows",
        docMd: "# transform",
        uiColor: "#f0f0f0",
        uiFgColor: "#101010",
      });

      expect(getDagTaskGroups(dag).get("transform")).toEqual({
        groupId: "transform",
        prefixGroupId: true,
        groupDisplayName: "Transform",
        tooltip: "cleans the rows",
        docMd: "# transform",
        uiColor: "#f0f0f0",
        uiFgColor: "#101010",
        taskIds: [],
        childGroupIds: [],
      });
    });

    it("treats an option set to undefined as unset", () => {
      const dag = new Dag("grouped");
      dag.taskGroup("checks", { prefixGroupId: undefined, tooltip: undefined });

      expect(getDagTaskGroups(dag).get("checks")).toEqual({
        groupId: "checks",
        prefixGroupId: true,
        taskIds: [],
        childGroupIds: [],
      });
    });

    describe("its ID, which follows Python's validate_group_key", () => {
      it("may hold letters of any script, digits, dashes and underscores", () => {
        const dag = new Dag("grouped");

        expect(dag.taskGroup("región-1_組").groupId).toBe("región-1_組");
      });

      it.each([
        ["a space", "two words"],
        ["a slash", "a/b"],
        ["a symbol", "cost$"],
      ])("rejects %s", (_label, groupId) => {
        const dag = new Dag("grouped");

        expect(() => dag.taskGroup(groupId)).toThrowError(
          `Task group ID "${groupId}" of Dag "grouped" has to be made of letters, digits, dashes and underscores`,
        );
      });

      it("allows 200 characters and rejects 201", () => {
        const dag = new Dag("grouped");
        dag.taskGroup("g".repeat(200));

        expect(() => dag.taskGroup("h".repeat(201))).toThrowError(
          /has 201 characters; at most 200 are allowed/,
        );
      });

      it("counts characters as Python's len() does, not UTF-16 units", () => {
        const dag = new Dag("grouped");
        // Each of these letters is two UTF-16 units, so the id is 400 units long.
        const groupId = "\u{20000}".repeat(200);

        expect(dag.taskGroup(groupId).groupId).toBe(groupId);
      });
    });

    it("rejects a group declared after the Dag was read", () => {
      const dag = new Dag("grouped");
      dag.task("extract", async () => undefined);
      finalizeDag(dag);

      expect(() => dag.taskGroup("late")).toThrowError(
        /Task group "late" cannot be added to Dag "grouped" after the Dag was read/,
      );
    });

    it("has no groups before any are declared", () => {
      expect(getDagTaskGroups(new Dag("plain")).size).toBe(0);
    });
  });

  it("exposes its task IDs in attachment order", () => {
    const dag = new Dag("ordered_dag");
    expect(dag.taskIds).toEqual([]);
    dag.task("extract", async () => undefined);
    dag.task("transform", async () => undefined);
    expect(dag.taskIds).toEqual(["extract", "transform"]);
  });

  it.each([
    ["inputs, which have their own argument", { inputs: {} }],
    ["a nested spec, left over from the old options object", { spec: {} }],
    ["an upstream reference", { upstream: { dagId: "d", taskId: "t" } }],
  ])("rejects %s in the task spec", (_label, spec) => {
    const dag = new Dag("example_dag");
    expect(() =>
      // @ts-expect-error exercising the runtime guard against an untyped caller.
      dag.task("transform", async () => undefined, undefined, spec),
    ).toThrowError(/Unknown option ".+" in the spec for Dag "example_dag" task "transform"/);
    expect(dag.taskIds).toEqual([]);
  });

  it("rejects duplicate taskIds within a Dag", () => {
    const dag = new Dag("example_dag");
    dag.task("dup", async () => undefined);
    expect(() => dag.task("dup", async () => undefined)).toThrowError(/already registered/);
  });

  it("allows the same taskId in different Dags", () => {
    const first = async () => "first";
    const second = async () => "second";
    const firstDag = new Dag("first_dag");
    const secondDag = new Dag("second_dag");
    firstDag.task("extract", first);
    secondDag.task("extract", second);

    const bundle = new Bundle();
    bundle.register(firstDag, secondDag);
    expect(bundle.getTaskHandler("first_dag", "extract")).toBe(first);
    expect(bundle.getTaskHandler("second_dag", "extract")).toBe(second);
  });

  it("accepts a Unicode dagId that Python's word-character rule allows", () => {
    const handler = async () => undefined;
    const dag = new Dag("café_dag");
    dag.task("任務", handler);
    const bundle = new Bundle();
    bundle.register(dag);
    expect(bundle.getTaskHandler("café_dag", "任務")).toBe(handler);
  });

  it("rejects non-function handlers", () => {
    const dag = new Dag("example_dag");
    // @ts-expect-error exercising the runtime guard against an untyped caller.
    expect(() => dag.task("x", "not a function")).toThrowError(/must be a function/);
  });

  it("rejects a dotted task id, which names a group that does not exist", () => {
    // A dotted id used to be accepted verbatim, giving a task whose id carries
    // a group prefix while the Dag holds no such group. `taskGroup(...)` is
    // what puts a task under a prefix now.
    const dag = new Dag("example_dag");

    expect(() => dag.task("transforms.normalize", async () => "ok")).toThrowError(
      /Task ID "transforms.normalize" of Dag "example_dag" cannot contain "\."/,
    );
    expect(dag.taskIds).toEqual([]);
  });

  it("names a task inside a group without the author writing the prefix", () => {
    const dag = new Dag("example_dag");
    dag.taskGroup("transforms").task("normalize", async () => "ok");
    const bundle = new Bundle(dag);

    expect(bundle.getTaskHandler("example_dag", "transforms.normalize")).toBeDefined();
    // And not the prefix or the leaf on its own.
    expect(bundle.getTaskHandler("example_dag", "transforms")).toBeUndefined();
    expect(bundle.getTaskHandler("example_dag", "normalize")).toBeUndefined();
  });
});

describe("an operator that does not enforce executionTimeout", () => {
  const waiter = (alternative?: string) =>
    brandOperator<Operator<void, void>>({
      operatorName: "WaitOperator",
      label: "wait",
      ...(alternative !== undefined && { executionTimeoutAlternative: alternative }),
      execute: async () => {
        throw new Error("not run");
      },
    });

  it("is rejected with an executionTimeout, naming the option that bounds it", () => {
    const dag = new Dag("d");

    expect(() =>
      dag.task("wait", waiter("pollTimeout"), undefined, { executionTimeout: 60 }),
    ).toThrowError(
      'Task "wait" of Dag "d" is a wait task, which does not enforce executionTimeout; use ' +
        "pollTimeout instead",
    );
    expect(dag.taskIds).toEqual([]);
  });

  it("takes the other options, and no executionTimeout", () => {
    const dag = new Dag("d");

    expect(() => dag.task("wait", waiter("pollTimeout"), undefined, { retries: 1 })).not.toThrow();
  });

  it("leaves an operator that does not name one free to take an executionTimeout", () => {
    const dag = new Dag("d");

    expect(() => dag.task("wait", waiter(), undefined, { executionTimeout: 60 })).not.toThrow();
  });
});

describe.each([true, "yes"])("returnsDagResult %j on a deciding task", (value) => {
  const spec = untyped<TaskOptions>({ returnsDagResult: value });

  it.each([
    [
      "dag.if",
      "Condition",
      "pick",
      (dag: Dag) => dag.if("pick", async () => true, undefined, spec),
    ],
    [
      'taskGroup("g").if',
      "Condition",
      "g.pick",
      (dag: Dag) => dag.taskGroup("g").if("pick", async () => true, undefined, spec),
    ],
    [
      "dag.switch",
      "Switch",
      "pick",
      (dag: Dag) => dag.switch("pick", async () => dag.task("a", async () => 1), undefined, spec),
    ],
    [
      'taskGroup("g").switch',
      "Switch",
      "g.pick",
      (dag: Dag) =>
        dag
          .taskGroup("g")
          .switch("pick", async () => dag.task("a", async () => 1), undefined, spec),
    ],
  ])(
    "is rejected by %s, as only a task, a setup or a teardown returns the Dag result",
    (method, kind, taskId, declare) => {
      const dag = new Dag("d");

      expect(() => declare(dag)).toThrowError(
        `${kind} "${taskId}" of Dag "d" sets returnsDagResult, which ${method} does not take: ` +
          "only a task, a setup or a teardown can return the Dag result",
      );
      expect(dag.taskIds).toEqual([]);
    },
  );
});

describe("returnsDagResult true with doXcomPush false", () => {
  it.each([
    ["dag.task", (dag: Dag, spec: object) => dag.task("t", async () => 1, undefined, spec)],
    ["dag.setup", (dag: Dag, spec: object) => dag.setup("t", async () => 1, undefined, spec)],
    ["dag.teardown", (dag: Dag, spec: object) => dag.teardown("t", async () => 1, undefined, spec)],
  ])("is rejected by %s when the task is declared", (_, declare) => {
    const dag = new Dag("d");

    expect(() => declare(dag, { returnsDagResult: true, doXcomPush: false })).toThrowError(
      'Task "t" of Dag "d" sets returnsDagResult and doXcomPush: false; a result task must push ' +
        "its return value, so leave doXcomPush unset",
    );
    expect(dag.taskIds).toEqual([]);
  });

  it("leaves a task that does not return the Dag result free to set doXcomPush false", () => {
    const dag = new Dag("d");

    dag.task("t", async () => 1, undefined, { returnsDagResult: false, doXcomPush: false });

    expect(dag.taskIds).toEqual(["t"]);
  });
});

describe("returnsDagResult true on a task from triggerDagRun", () => {
  it.each([
    [
      "dag.task",
      (dag: Dag, spec: object) => dag.task(triggerDagRun({ dagId: "downstream" }), undefined, spec),
    ],
    [
      "dag.teardown",
      (dag: Dag, spec: object) =>
        dag.teardown(triggerDagRun({ dagId: "downstream" }), undefined, spec),
    ],
    [
      "dag.setup",
      (dag: Dag, spec: object) =>
        dag.setup(triggerDagRun({ dagId: "downstream" }), undefined, spec),
    ],
    [
      'taskGroup("g").task',
      (dag: Dag, spec: object) =>
        dag.taskGroup("g").task(triggerDagRun({ dagId: "downstream" }), undefined, spec),
    ],
  ])("is rejected by %s, as such a task returns no value", (_, declare) => {
    const dag = new Dag("d");

    expect(() => declare(dag, { taskId: "trigger", returnsDagResult: true })).toThrowError(
      /^Task "(g\.)?trigger" of Dag "d" is a triggerDagRun task, which returns no value, so it cannot set returnsDagResult$/,
    );
    expect(dag.taskIds).toEqual([]);
  });
});
