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

import { describe, expect, it, vi } from "vitest";

import type { CoordinatorClient } from "../../src/coordinator/client.js";
import {
  ArgBindingFailure,
  finishBindings,
  rejectUnfinishedBinding,
  rejectUnknownFields,
  resolveMappedBindings,
  type ArgBindingOutcome,
} from "../../src/coordinator/mapped-args.js";
import type { ArgBindingsResult } from "../../src/generated/supervisor.js";
import { Dag, finalizeDag, getDagTaskMappings, type MappingRecord } from "../../src/sdk/dag.js";
import { SkipError } from "../../src/sdk/skip.js";
import { untyped } from "../helpers/casts.js";

type Resolved = ArgBindingsResult["bindings"][number];

const literal = (name: string, value: unknown, extra: Record<string, unknown> = {}) =>
  ({ name, kind: "literal", value, ...extra }) as Resolved;

/** The record of task `t`, which `declare` maps over a list producer `src`. */
function recordOf(declare: (dag: Dag, src: ReturnType<typeof makeSource>) => void): MappingRecord {
  const dag = new Dag("d");
  declare(dag, makeSource(dag));
  finalizeDag(dag);
  return getDagTaskMappings(dag).get("t")!;
}

function makeSource(dag: Dag) {
  return dag.task("src", async (): Promise<string[]> => [" a ", "b"]);
}

async function failureOf(work: () => unknown): Promise<ArgBindingFailure> {
  try {
    await work();
  } catch (err) {
    expect(err).toBeInstanceOf(ArgBindingFailure);
    return err as ArgBindingFailure;
  }
  throw new Error("expected an ArgBindingFailure");
}

function outcomeOf(work: () => unknown): ArgBindingOutcome {
  try {
    work();
  } catch (err) {
    return (err as ArgBindingFailure).outcome;
  }
  throw new Error("expected an ArgBindingFailure");
}

describe("finishBindings", () => {
  it("passes a value and a sequence through, as the sidecar resolved them", () => {
    const sequence = { name: "all", kind: "sequence", task_id: "up" } as Resolved;

    const finished = finishBindings(
      [literal("row", " a "), sequence, literal("none", null)],
      undefined,
    );

    expect(finished).toEqual([
      { name: "row", kind: "literal", value: " a " },
      sequence,
      { name: "none", kind: "literal", value: null },
    ]);
  });

  it("keeps the schema of a value that no function touched", () => {
    const schema = { format: "int64" };
    const [finished] = finishBindings([literal("count", 3, { value_schema: schema })], undefined);
    expect(finished).toEqual({ name: "count", kind: "literal", value: 3, value_schema: schema });
  });

  it("treats a missing value as null, as Airflow leaves out a null literal", () => {
    const [finished] = finishBindings([{ name: "row", kind: "literal" } as Resolved], undefined);
    expect(finished).toMatchObject({ name: "row", value: null });
  });

  describe("apply_map", () => {
    it("applies the argument's own functions, in call order", () => {
      const calls: string[] = [];
      const record = recordOf((dag, src) => {
        dag
          .task("t", async ({ row }: { row: string }) => row)
          .expand({
            row: src
              .map((v) => {
                calls.push(`trim ${v}`);
                return v.trim();
              })
              .map((v) => {
                calls.push(`upper ${v}`);
                return v.toUpperCase();
              }),
          });
      });

      const [finished] = finishBindings([literal("row", " a ", { apply_map: true })], record);

      expect(finished).toEqual({ name: "row", kind: "literal", value: "A" });
      expect(calls).toEqual(["trim  a ", "upper a"]);
    });

    it("applies each argument's functions to that argument only", () => {
      const record = recordOf((dag, src) => {
        dag
          .task("t", async ({ a, b }: { a: string; b: string }) => a + b)
          .expand({ a: src.map((v) => v.trim()), b: src.map((v) => `${v}!`) });
      });

      const finished = finishBindings(
        [literal("a", " x ", { apply_map: true }), literal("b", " x ", { apply_map: true })],
        record,
      );

      expect(finished.map((binding) => "value" in binding && binding.value)).toEqual(["x", " x !"]);
    });

    it("drops the schema of a value a function replaced", () => {
      const record = recordOf((dag, src) => {
        dag.task("t", async ({ n }: { n: number }) => n).expand({ n: src.map((v) => v.length) });
      });

      const [finished] = finishBindings(
        [literal("n", " a ", { apply_map: true, value_schema: { type: "string" } })],
        record,
      );

      expect(finished).toEqual({ name: "n", kind: "literal", value: 3 });
    });

    it("leaves out an argument whose map() function returns undefined, so its default applies", () => {
      const record = recordOf((dag, src) => {
        dag
          .task("t", async (_args: { path: string; min?: number }) => 1)
          .expand({ path: ["a"], min: src.map(() => undefined) });
      });

      const finished = finishBindings(
        [literal("path", "a"), literal("min", "x", { apply_map: true })],
        record,
      );

      expect(finished).toEqual([{ name: "path", kind: "literal", value: "a" }]);
    });

    it("leaves a binding without apply_map alone even when the Dag holds functions", () => {
      const fn = vi.fn((v: string) => v.trim());
      const record = recordOf((dag, src) => {
        dag.task("t", async ({ row }: { row: string }) => row).expand({ row: src.map(fn) });
      });

      const [finished] = finishBindings([literal("row", " a ")], record);

      expect(finished).toMatchObject({ value: " a " });
      expect(fn).not.toHaveBeenCalled();
    });

    it("hands a [key, value] pair of a dict to the function as a two-item array", () => {
      // A producer's dict gives each instance its pair, `["uk", 3]`, which the sidecar leaves whole.
      const record = recordOf((dag) => {
        const pairs = dag.task("pairs", async (): Promise<Record<string, number>> => ({ uk: 3 }));
        dag
          .task("t", async ({ entry }: { entry: string }) => entry)
          .expand({ entry: pairs.map((pair) => `${pair[0]}=${String(pair[1])}`) });
      });

      const [finished] = finishBindings([literal("entry", ["uk", 3], { apply_map: true })], record);

      expect(finished).toMatchObject({ value: "uk=3" });
    });

    it.each([
      ["no record at all", undefined],
      [
        "a record with no map() for the argument",
        recordOf((dag, src) => {
          dag.task("t", async ({ row }: { row: string }) => row).expand({ row: src });
        }),
      ],
    ])("fails without a retry when asked to map and there is %s", (_label, record) => {
      const failure = finishBindings.bind(null, [literal("row", "a", { apply_map: true })], record);
      expect(outcomeOf(failure)).toBe("fail_without_retry");
      expect(failure).toThrowError(/asks the runtime to apply map\(\) functions/);
    });
  });

  describe("a failing function", () => {
    const recordWith = (fn: (value: string) => unknown) =>
      recordOf((dag, src) => {
        dag
          .task("t", async ({ row }: { row: string }) => row)
          .expand({ row: src.map(untyped<never>(fn)) });
      });
    const bindings = [literal("row", "a", { apply_map: true })];

    it("skips the instance on a SkipError, with its message", async () => {
      const record = recordWith(() => {
        throw new SkipError("c.csv is not wanted");
      });

      const failure = await failureOf(() => finishBindings(bindings, record));

      expect(failure.outcome).toBe("skip");
      expect(failure.message).toBe("c.csv is not wanted");
    });

    it("skips the instance on a SkipError from another copy of the SDK", async () => {
      // Another resolved copy of the package has its own SkipError class, which carries the brand.
      const foreign = new Error("from the other copy");
      Object.defineProperty(foreign, Symbol.for("airflow.ts-sdk.SkipError"), { value: true });
      const record = recordWith(() => {
        throw foreign;
      });

      const failure = await failureOf(() => finishBindings(bindings, record));

      expect(failure.outcome).toBe("skip");
    });

    it("fails the instance with its retries on any other error", async () => {
      const record = recordWith(() => {
        throw new TypeError("not a path");
      });

      const failure = await failureOf(() => finishBindings(bindings, record));

      expect(failure.outcome).toBe("fail");
      expect(failure.message).toBe("A map() function failed: not a path");
      expect(failure.cause).toBeInstanceOf(TypeError);
    });

    it("fails without a retry when a function returns a promise, and drops its rejection", async () => {
      const rejected = Promise.reject(new Error("later"));
      const record = recordWith(() => rejected);

      const failure = await failureOf(() => finishBindings(bindings, record));

      expect(failure.outcome).toBe("fail_without_retry");
      expect(failure.message).toMatch(/returned a promise; map\(\) takes a synchronous function/);
      // Nothing awaits it, so the rejection must be handled or Node would end the process.
      await expect(rejected).rejects.toThrowError("later");
    });
  });

  describe("expandKwargs", () => {
    const recordOfKwargs = (fn: (value: string) => Record<string, unknown>) =>
      recordOf((dag, src) => {
        dag
          .task("t", async (_args: { path: string; bucket: string }) => 1)
          .partial({ bucket: "raw" })
          .expandKwargs(untyped<never>(src.map(untyped<never>(fn))));
      });

    it("takes a key of the dict the functions built, after them", () => {
      const record = recordOfKwargs((v) => ({ path: v.trim() }));

      const finished = finishBindings(
        [
          literal("path", " a ", { apply_map: true, kwarg: "path" }),
          literal("bucket", "raw", { apply_map: true, kwarg: "bucket", fallback: "raw" }),
        ],
        record,
      );

      expect(finished).toEqual([
        { name: "path", kind: "literal", value: "a" },
        { name: "bucket", kind: "literal", value: "raw" },
      ]);
    });

    it.each([["raw"], [0], [false], [null]])(
      "uses the fallback %j when the dict has no such key",
      (fallback) => {
        const record = recordOfKwargs((v) => ({ path: v }));

        const finished = finishBindings(
          [
            literal("path", "a", { apply_map: true, kwarg: "path" }),
            literal("bucket", "a", { apply_map: true, kwarg: "bucket", fallback }),
          ],
          record,
        );

        expect(finished[1]).toMatchObject({ name: "bucket", value: fallback });
      },
    );

    it("uses the fallback when the map()-built dict sets the key to undefined", () => {
      const record = recordOfKwargs((v) => ({ path: v, bucket: undefined }));

      const finished = finishBindings(
        [
          literal("path", "a", { apply_map: true, kwarg: "path" }),
          literal("bucket", "a", { apply_map: true, kwarg: "bucket", fallback: "raw" }),
        ],
        record,
      );

      expect(finished[1]).toMatchObject({ name: "bucket", value: "raw" });
    });

    it("keeps a null the map()-built dict holds, and drops only undefined", () => {
      const record = recordOfKwargs((v) => ({ path: v, bucket: null, extra: undefined }));

      const finished = finishBindings(
        [
          literal("path", "a", { apply_map: true, kwarg: "path" }),
          literal("bucket", "a", { apply_map: true, kwarg: "bucket", fallback: "raw" }),
        ],
        record,
      );

      expect(finished).toEqual([
        { name: "path", kind: "literal", value: "a" },
        { name: "bucket", kind: "literal", value: null },
      ]);
    });

    it("prefers the dict's value over the fallback", () => {
      const record = recordOfKwargs((v) => ({ path: v, bucket: "mine" }));

      const finished = finishBindings(
        [
          literal("path", "a", { apply_map: true, kwarg: "path" }),
          literal("bucket", "a", { apply_map: true, kwarg: "bucket", fallback: "raw" }),
        ],
        record,
      );

      expect(finished[1]).toMatchObject({ value: "mine" });
    });

    it("fails the instance, with its retries, when the key is missing and there is no fallback", async () => {
      const record = recordOfKwargs((v) => ({ path: v }));

      const failure = await failureOf(() =>
        finishBindings(
          [
            literal("path", "a", { apply_map: true, kwarg: "path" }),
            literal("bucket", "a", { apply_map: true, kwarg: "bucket" }),
          ],
          record,
        ),
      );

      expect(failure.outcome).toBe("fail");
      expect(failure.message).toBe('Argument "bucket" has no value at this map index');
    });

    it("fails the instance when a map()-built dict holds a key no argument names", async () => {
      const record = recordOfKwargs((v) => ({ path: v, nope: 1, also: 2 }));

      const failure = await failureOf(() =>
        finishBindings(
          [
            literal("path", "a", { apply_map: true, kwarg: "path" }),
            literal("bucket", "a", { apply_map: true, kwarg: "bucket", fallback: "raw" }),
          ],
          record,
        ),
      );

      expect(failure.outcome).toBe("fail");
      expect(failure.message).toBe(
        "expandKwargs() has unknown parameters at this map index: nope, also",
      );
    });

    it("leaves out a key the map()-built dict sets to undefined, so the handler's default applies", () => {
      const record = recordOf((dag, src) => {
        dag
          .task("t", async (_args: { path: string; min?: number }) => 1)
          .partial({ min: 7 })
          .expandKwargs(src.map((v) => ({ path: v, min: undefined })));
      });

      const finished = finishBindings(
        [literal("min", 7), literal("**", "a", { spread: true, apply_map: true })],
        record,
      );

      expect(finished).toEqual([
        { name: "min", kind: "literal", value: 7 },
        { name: "path", kind: "literal", value: "a" },
      ]);
    });

    it("fails the instance when the item is not a dict", async () => {
      const record = recordOfKwargs(untyped<never>((v: string) => v.length));

      const failure = await failureOf(() =>
        finishBindings([literal("path", "a", { apply_map: true, kwarg: "path" })], record),
      );

      expect(failure.outcome).toBe("fail");
      expect(failure.message).toMatch(/must be a plain object, not a number/);
    });

    it("runs the functions once for every argument that reads the dict", () => {
      const fn = vi.fn((v: string) => ({ path: v.trim(), bucket: "mine" }));
      const record = recordOfKwargs(fn);

      finishBindings(
        [
          literal("path", " a ", { apply_map: true, kwarg: "path" }),
          literal("bucket", " a ", { apply_map: true, kwarg: "bucket", fallback: "raw" }),
        ],
        record,
      );

      expect(fn).toHaveBeenCalledTimes(1);
    });
  });

  describe("spread", () => {
    const literalListRecord = recordOf((dag) => {
      dag
        .task("t", async (_args: { path: string; bucket: string; min?: number }) => 1)
        .partial({ bucket: "raw" })
        .expandKwargs([{ path: "a.csv" }, { path: "bb.csv", min: 10 }]);
    });

    it("merges the dict's keys into the arguments, after the partial ones", () => {
      const finished = finishBindings(
        [literal("bucket", "raw"), literal("**", { path: "bb.csv", min: 10 }, { spread: true })],
        literalListRecord,
      );

      expect(finished).toEqual([
        { name: "bucket", kind: "literal", value: "raw" },
        { name: "path", kind: "literal", value: "bb.csv" },
        { name: "min", kind: "literal", value: 10 },
      ]);
    });

    it("applies the functions of the expandKwargs source before it spreads", () => {
      const record = recordOf((dag, src) => {
        dag
          .task("t", async (_args: { path: string }) => 1)
          .expandKwargs(src.map((v) => ({ path: v.trim() })));
      });

      const finished = finishBindings(
        [literal("**", " a ", { spread: true, apply_map: true })],
        record,
      );

      expect(finished).toEqual([{ name: "path", kind: "literal", value: "a" }]);
    });

    it("fails the instance when a key is one partial() also sets", async () => {
      const failure = await failureOf(() =>
        finishBindings(
          [literal("bucket", "raw"), literal("**", { bucket: "other" }, { spread: true })],
          literalListRecord,
        ),
      );

      expect(failure.outcome).toBe("fail");
      expect(failure.message).toBe(
        'expandKwargs() gave "bucket" at this map index, which partial() also sets',
      );
    });

    it("fails the instance when the map()-built dict has a symbol key", async () => {
      const record = recordOf((dag, src) => {
        dag
          .task("t", async (_args: { path: string }) => 1)
          .expandKwargs(src.map((v) => ({ path: v, [Symbol("extra")]: 1 })));
      });

      const failure = await failureOf(() =>
        finishBindings([literal("**", "a", { spread: true, apply_map: true })], record),
      );

      expect(failure.outcome).toBe("fail");
      expect(failure.message).toBe(
        "expandKwargs() has a key that is a symbol at this map index, Symbol(extra); an argument " +
          "name is a string",
      );
    });

    it("fails the instance when the item is not a dict", async () => {
      const failure = await failureOf(() =>
        finishBindings([literal("**", ["a"], { spread: true })], literalListRecord),
      );

      expect(failure.message).toMatch(
        /The expandKwargs\(\) item must be a plain object, not an array/,
      );
    });

    it("spreads an empty dict into nothing", () => {
      expect(finishBindings([literal("**", {}, { spread: true })], literalListRecord)).toEqual([]);
    });
  });
});

describe("a binding kind this SDK does not bind", () => {
  it.each([
    [{ name: "row", kind: "xcom", task_id: "up" }, /^Task argument "row" has binding kind "xcom"/],
    [{ name: "row", kind: "param" }, /^Task argument "row" has binding kind "param"/],
    [{ name: "row", kind: "dataset" }, /^Task argument "row" has binding kind "dataset"/],
    [{ kind: "kwargs" }, /^A task argument has binding kind "kwargs"/],
  ])("fails %j without a retry instead of binding a null", async (binding, message) => {
    const failure = await failureOf(() => finishBindings([untyped<Resolved>(binding)], undefined));

    expect(failure.outcome).toBe("fail_without_retry");
    expect(failure.message).toMatch(message);
    expect(failure.message).toMatch(/cannot bind; upgrade it to match this Airflow release$/);
  });

  it("fails the instance when the sidecar sends one among good bindings", async () => {
    const failure = await failureOf(() =>
      finishBindings(
        [literal("a", 1), untyped<Resolved>({ name: "b", kind: "xcom", task_id: "up" })],
        undefined,
      ),
    );

    expect(failure.outcome).toBe("fail_without_retry");
  });

  it("fails the task from resolveMappedBindings before the handler can run", async () => {
    const resolveArgBindings = vi.fn(async () => ({
      type: "ArgBindingsResult",
      bindings: [{ name: "row", kind: "xcom", task_id: "up" }],
    }));
    const client = untyped<CoordinatorClient>({ resolveArgBindings });

    const failure = await failureOf(() =>
      resolveMappedBindings(
        { serializedDag: () => ({ tasks: [], task_group: {} }), record: undefined },
        client,
      ),
    );

    expect(failure.outcome).toBe("fail_without_retry");
    expect(failure.message).toMatch(/Task argument "row" has binding kind "xcom"/);
  });
});

describe("a field this SDK does not know", () => {
  it("fails without a retry, naming the field", async () => {
    const failure = await failureOf(() =>
      finishBindings([literal("row", 1, { transform: "x" })], undefined),
    );

    expect(failure.outcome).toBe("fail_without_retry");
    expect(failure.message).toMatch(
      /Task argument "row" has the field "transform", which this version of @apache-airflow\/ts-sdk cannot bind/,
    );
  });

  it.each([
    "name",
    "kind",
    "value",
    "value_schema",
    "from_default",
    "task_id",
    "apply_map",
    "kwarg",
    "fallback",
    "spread",
  ])("accepts %s", (field) => {
    expect(() => rejectUnknownFields({ name: "x", [field]: null })).not.toThrow();
  });

  it("names every unknown field and an unnamed argument", () => {
    expect(() => rejectUnknownFields({ one: 1, two: 2 })).toThrowError(
      /A task argument has the field "one", "two"/,
    );
  });
});

describe("rejectUnfinishedBinding", () => {
  it.each([
    [{ apply_map: true }, "apply map() functions"],
    [{ kwarg: "k" }, "take a key of an expandKwargs() dict"],
    [{ spread: true }, "spread an expandKwargs() dict"],
  ])("refuses a binding that asks the runtime to do %j", (extra, work) => {
    const binding = untyped<never>({ name: "row", kind: "literal", ...extra });
    expect(() => rejectUnfinishedBinding(binding)).toThrowError(
      new RegExp(`asks the runtime to ${work.replace(/[()]/g, "\\$&")}`),
    );
    expect(outcomeOf(() => rejectUnfinishedBinding(binding))).toBe("fail_without_retry");
  });

  it("accepts a binding with the default values of those fields", () => {
    expect(() =>
      rejectUnfinishedBinding({
        name: "row",
        kind: "literal",
        apply_map: false,
        kwarg: null,
        spread: false,
      }),
    ).not.toThrow();
  });
});

describe("resolveMappedBindings", () => {
  const task = (record?: MappingRecord) => ({
    serializedDag: () => ({ tasks: [], task_group: {} }),
    record,
  });

  function clientReplying(reply: unknown) {
    const resolveArgBindings = vi.fn(async () => reply);
    return { client: untyped<CoordinatorClient>({ resolveArgBindings }), resolveArgBindings };
  }

  it("sends the serialized Dag and finishes what the sidecar answers", async () => {
    const dag = { tasks: [{ __type: "operator" }], task_group: { children: {} } };
    const { client, resolveArgBindings } = clientReplying({
      type: "ArgBindingsResult",
      bindings: [literal("row", "a")],
    });

    const finished = await resolveMappedBindings(
      { serializedDag: () => dag, record: undefined },
      client,
    );

    expect(resolveArgBindings).toHaveBeenCalledWith(dag);
    expect(finished).toEqual([{ name: "row", kind: "literal", value: "a" }]);
  });

  it.each([["skip"], ["fail"], ["fail_without_retry"]] as const)(
    "ends the task as the sidecar says for %s",
    async (outcome) => {
      const { client } = clientReplying({ type: "ArgBindingsFailed", outcome, error: "no row 7" });

      const failure = await failureOf(() => resolveMappedBindings(task(), client));

      expect(failure.outcome).toBe(outcome);
      expect(failure.message).toBe("Failed to resolve the task's arguments: no row 7");
    },
  );

  it("fails the task when the request itself fails", async () => {
    const client = untyped<CoordinatorClient>({
      resolveArgBindings: vi.fn(async () => {
        throw new Error("ResolveArgBindings failed: API_SERVER_ERROR");
      }),
    });

    await expect(resolveMappedBindings(task(), client)).rejects.toThrowError(/API_SERVER_ERROR/);
  });
});
