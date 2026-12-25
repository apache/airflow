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
import {
  Dag,
  finalizeDag,
  getDagOrderEdges,
  getDagTaskGroups,
  getDagTaskInputs,
  getDagTaskRecords,
  Label,
  type Condition,
  type TaskRef,
} from "../../src/sdk/dag.js";
import { serializeDag } from "../../src/coordinator/serde.js";
import type { CoordinatorClient } from "../../src/coordinator/client.js";
import { runInTaskScope, type TaskContext } from "../../src/sdk/task.js";
import { fakeOf } from "../helpers/casts.js";

function gatedDag(dagId = "d", holds: boolean | unknown = true) {
  const dag = new Dag(dagId);
  const ifReady = dag.task("load_if_ready", async () => undefined);
  const fallback = dag.task("load_fallback", async () => undefined);
  const gated = dag.if(async () => holds as boolean, undefined, { taskId: "has_rows" });
  return { dag, ifReady, fallback, gated };
}

async function runHandler(dag: Dag, taskId: string, args: unknown = {}) {
  const skipDownstreamTasks = vi.fn(async () => undefined);
  const setXCom = vi.fn(async () => undefined);
  const client = fakeOf<CoordinatorClient>({ skipDownstreamTasks, setXCom });
  const ctx = fakeOf<TaskContext>({ dagId: dag.dagId, taskId });
  const handler = getDagTaskRecords(dag).get(taskId)!.fn;
  const returned = await runInTaskScope({ ctx, client }, () =>
    (handler as (args: unknown) => Promise<unknown>)(args),
  );
  return { returned, skipDownstreamTasks, setXCom };
}

describe("dag.if", () => {
  it("serializes the condition as a task that decides skips", () => {
    const { dag, ifReady, fallback, gated } = gatedDag();
    gated.whenTrue(ifReady).whenFalse(fallback);

    const tasks = (serializeDag(dag, "", ".") as { tasks: { __var: Record<string, unknown> }[] })
      .tasks;
    const byId = new Map(tasks.map(({ __var }) => [__var["task_id"] as string, __var]));
    expect(byId.get("has_rows")?.["_can_skip_downstream"]).toBe(true);
    expect(byId.get("load_if_ready")).not.toHaveProperty("_can_skip_downstream");
  });

  it("serializes the spec given to the condition", () => {
    const { dag, ifReady } = gatedDag();
    dag
      .if(async () => true, undefined, { taskId: "is_weekday", retries: 2, queue: "q" })
      .whenTrue(ifReady);

    const tasks = (serializeDag(dag, "", ".") as { tasks: { __var: Record<string, unknown> }[] })
      .tasks;
    expect(tasks.find(({ __var }) => __var["task_id"] === "is_weekday")?.__var).toMatchObject({
      retries: 2,
      queue: "q",
    });
  });

  it("draws an order-only edge to each branch, since no value flows", () => {
    const { dag, ifReady, fallback, gated } = gatedDag();
    gated.whenTrue(ifReady).whenFalse(fallback);

    expect(getDagOrderEdges(dag)).toEqual([
      { upstream: "has_rows", downstream: "load_if_ready" },
      { upstream: "has_rows", downstream: "load_fallback" },
    ]);
  });

  it("keeps the condition's own arguments and its return value", async () => {
    const dag = new Dag("d");
    const loaded = dag.task("load", async () => undefined);
    const extracted = dag.task("extract", async () => 3);
    dag
      .if(
        async ({ rows }: { rows: number }) => rows > 0,
        { rows: extracted },
        { taskId: "has_rows" },
      )
      .whenTrue(loaded);

    expect(getDagTaskInputs(dag).get("has_rows")).toEqual({ rows: extracted });
    expect((await runHandler(dag, "has_rows", { rows: 2 })).returned).toBe(true);
    expect((await runHandler(dag, "has_rows", { rows: 0 })).returned).toBe(false);
  });

  it("takes its inputs without a task id", () => {
    const dag = new Dag("d");
    const loaded = dag.task("load", async () => undefined);
    const extracted = dag.task("extract", async () => 3);
    async function hasRows({ rows }: { rows: number }): Promise<boolean> {
      return rows > 0;
    }
    dag.if(hasRows, { rows: extracted }).whenTrue(loaded);

    expect(getDagTaskInputs(dag).get("hasRows")).toEqual({ rows: extracted });
  });

  it("takes its id first, as dag.task does", () => {
    const dag = new Dag("d");
    const loaded = dag.task("load", async () => undefined);
    const published = dag.task("publish", async () => undefined);
    const extracted = dag.task("extract", async () => 3);
    dag
      .if("has_rows", async ({ rows }: { rows: number }) => rows > 0, { rows: extracted })
      .whenTrue(loaded);
    dag
      .taskGroup("checks")
      .if("is_ready", async () => true, undefined, { retries: 2 })
      .whenTrue(published);

    expect(getDagTaskInputs(dag).get("has_rows")).toEqual({ rows: extracted });
    expect(getDagTaskRecords(dag).get("checks.is_ready")?.spec).toEqual({ retries: 2 });
  });

  it("requires the handler's inputs at compile time", () => {
    const dag = new Dag("d");
    async function hasRows({ rows }: { rows: number }): Promise<boolean> {
      return rows > 0;
    }

    // @ts-expect-error -- hasRows needs { rows }.
    expect(() => dag.if(hasRows, undefined, { taskId: "has_rows" })).not.toThrow();
  });

  it("takes the condition's id from the handler's name", () => {
    const dag = new Dag("d");
    const loaded = dag.task("load", async () => undefined);
    async function hasRows(): Promise<boolean> {
      return true;
    }
    const gate = dag.if(hasRows);
    gate.whenTrue(loaded);

    expect(gate.taskId).toBe("hasRows");
    expect(dag.taskIds).toEqual(["load", "hasRows"]);
  });

  describe("at run time", () => {
    it("skips the whenFalse branch when the condition holds", async () => {
      const { dag, ifReady, fallback, gated } = gatedDag();
      gated.whenTrue(ifReady).whenFalse(fallback);

      const { skipDownstreamTasks, setXCom } = await runHandler(dag, "has_rows");

      expect(skipDownstreamTasks).toHaveBeenCalledWith(["load_fallback"]);
      expect(setXCom).toHaveBeenCalledWith({
        key: "skipmixin_key",
        value: { skipped: ["load_fallback"] },
      });
    });

    it("skips the whenTrue branch when it does not", async () => {
      const { dag, ifReady, fallback, gated } = gatedDag("d", false);
      gated.whenTrue(ifReady).whenFalse(fallback);

      const { skipDownstreamTasks } = await runHandler(dag, "has_rows");

      expect(skipDownstreamTasks).toHaveBeenCalledWith(["load_if_ready"]);
    });

    it("skips nothing, and records nothing, when a one-sided condition holds", async () => {
      const { dag, ifReady, gated } = gatedDag();
      gated.whenTrue(ifReady);

      const { skipDownstreamTasks, setXCom } = await runHandler(dag, "has_rows");

      expect(skipDownstreamTasks).not.toHaveBeenCalled();
      expect(setXCom).not.toHaveBeenCalled();
    });

    it("skips only its own branch when a one-sided condition fails", async () => {
      const { dag, ifReady, gated } = gatedDag("d", false);
      gated.whenTrue(ifReady);

      const { skipDownstreamTasks } = await runHandler(dag, "has_rows");

      expect(skipDownstreamTasks).toHaveBeenCalledWith(["load_if_ready"]);
    });

    it.each([
      ["a string", "yes"],
      ["null", null],
      ["a number", 1],
      ["a bigint", 1n],
    ])("fails the task when the condition returns %s", async (_label, value) => {
      const { dag, ifReady, gated } = gatedDag("d", value);
      gated.whenTrue(ifReady);

      await expect(runHandler(dag, "has_rows")).rejects.toThrow(
        /Condition "has_rows" of Dag "d" returned .* rather than a boolean/,
      );
    });
  });

  it("carries edges of its own, like any task", () => {
    const { dag, ifReady, gated } = gatedDag();
    const extracted = dag.task("extract", async () => undefined);
    gated.whenTrue(ifReady);

    gated.after(extracted);

    expect(getDagOrderEdges(dag)).toContainEqual({
      upstream: "extract",
      downstream: "has_rows",
    });
  });

  it("stands at the other end of an edge, as Go's .After(gate) does", () => {
    const { dag, ifReady, gated } = gatedDag();
    const notified = dag.task("notify", async () => undefined);
    gated.whenTrue(ifReady);

    notified.after(gated);

    expect(getDagOrderEdges(dag)).toContainEqual({ upstream: "has_rows", downstream: "notify" });
  });

  it("declares a condition in a task group, under the group's prefix", async () => {
    const dag = new Dag("d");
    const ifReady = dag.task("load_if_ready", async () => undefined);
    const fallback = dag.task("load_fallback", async () => undefined);
    const gate = dag.taskGroup("checks").if(async () => true, undefined, { taskId: "has_rows" });
    gate.whenTrue(ifReady).whenFalse(fallback);

    expect(gate.taskId).toBe("checks.has_rows");
    expect(getDagTaskGroups(dag).get("checks")?.taskIds).toEqual(["checks.has_rows"]);
    const { skipDownstreamTasks } = await runHandler(dag, "checks.has_rows");
    expect(skipDownstreamTasks).toHaveBeenCalledWith(["load_fallback"]);
  });

  it("is not thenable, so awaiting it hands back the condition", async () => {
    const gate = new Dag("d").if("has_rows", async () => true);

    await expect(Promise.resolve(gate)).resolves.toBe(gate);
  });

  it("names its branches in either order", async () => {
    const { dag, ifReady, fallback, gated } = gatedDag("d", false);
    expect(gated.whenFalse(fallback).whenTrue(ifReady)).toBe(gated);
    finalizeDag(dag);

    const { skipDownstreamTasks } = await runHandler(dag, "has_rows");
    expect(skipDownstreamTasks).toHaveBeenCalledWith(["load_if_ready"]);
  });

  it("takes another condition as a branch", () => {
    const { dag, ifReady, gated } = gatedDag();
    const inner = dag.if(async () => true, undefined, { taskId: "is_weekday" });
    inner.whenTrue(ifReady);

    gated.whenTrue(inner);

    expect(getDagOrderEdges(dag)).toContainEqual({
      upstream: "has_rows",
      downstream: "is_weekday",
    });
  });

  it("labels a branch edge redrawn from the condition", () => {
    const { dag, ifReady, gated } = gatedDag();
    gated.whenTrue(ifReady);

    gated.before(Label.of("rows found").on(ifReady));

    expect(getDagOrderEdges(dag)).toContainEqual({
      upstream: "has_rows",
      downstream: "load_if_ready",
      label: "rows found",
    });
  });

  describe("rejects", () => {
    it("a labelled branch", () => {
      const { ifReady, gated } = gatedDag();

      // @ts-expect-error exercising the runtime guard against an untyped caller.
      expect(() => gated.whenTrue(Label.of("rows found").on(ifReady))).toThrowError(
        'The "whenTrue" branch of "has_rows" of Dag "d" was given Label.of(...).on(...); label a ' +
          'branch edge by redrawing it from "has_rows" with before(Label.of("text").on(task))',
      );
    });

    it("a task group as a branch", () => {
      const { dag, gated } = gatedDag();
      const group = dag.taskGroup("staging");

      // @ts-expect-error exercising the runtime guard against an untyped caller.
      expect(() => gated.whenTrue(group)).toThrowError(
        /The "whenTrue" branch of Dag "d" condition "has_rows" has to be a task, not a task group/,
      );
    });

    it("a branch taken from another Dag", () => {
      const { gated } = gatedDag("here");
      const { ifReady: foreign } = gatedDag("there");

      expect(() => gated.whenTrue(foreign)).toThrowError(
        /the "whenTrue" branch of "has_rows" cannot reach Dag "there" node "load_if_ready"/,
      );
    });

    it.each([
      ["a plain object", { dagId: "d", taskId: "load_if_ready" }],
      ["a string", "load_if_ready"],
      ["null", null],
    ])("%s where a branch belongs", (_label, value) => {
      const { gated } = gatedDag();

      expect(() => gated.whenTrue(value as TaskRef)).toThrowError(
        /the "whenTrue" branch of "has_rows" on Dag "d" takes tasks and task groups/,
      );
    });

    it.each([
      ["whenTrue first", (gated: Condition, task: TaskRef) => gated.whenTrue(task).whenFalse(task)],
      [
        "whenFalse first",
        (gated: Condition, task: TaskRef) => gated.whenFalse(task).whenTrue(task),
      ],
    ])("both branches naming the same task, %s", (_, nameBoth) => {
      const { ifReady, gated } = gatedDag();

      expect(() => nameBoth(gated, ifReady)).toThrowError(
        /Both branches of Dag "d" condition "has_rows" are "load_if_ready", so the condition decides nothing/,
      );
    });

    it("a second whenFalse branch", () => {
      const { ifReady, fallback, gated } = gatedDag();
      const chain = gated.whenTrue(ifReady);
      chain.whenFalse(fallback);

      expect(() => chain.whenFalse(fallback)).toThrowError(
        /Condition "has_rows" of Dag "d" already has a "whenFalse" branch/,
      );
    });

    it("a second whenTrue branch", () => {
      const { ifReady, fallback, gated } = gatedDag();
      gated.whenTrue(ifReady);

      expect(() => gated.whenTrue(fallback)).toThrowError(
        /Condition "has_rows" of Dag "d" already has a "whenTrue" branch/,
      );
    });

    it("a condition that names no branch, when the Dag is read", () => {
      const { dag } = gatedDag();

      expect(() => finalizeDag(dag)).toThrowError(
        /Condition "has_rows" of Dag "d" has no whenTrue branch/,
      );
    });

    it("a condition that names only whenFalse, when the Dag is read, as Go requires Then", () => {
      const { dag, fallback, gated } = gatedDag();
      gated.whenFalse(fallback);

      expect(() => finalizeDag(dag)).toThrowError(
        /Condition "has_rows" of Dag "d" has no whenTrue branch/,
      );
    });
  });
});
