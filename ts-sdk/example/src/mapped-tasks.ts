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

// Task mapping in a Dag definition.
//
// `ts_mapped_tasks` has one task for each form of `expand`, `expandKwargs`, `partial`, `map`, `zip` and
// `concat`, a mapped task that skips an element, and a reduce over a mapped task. `ts_mapped_tasks_failures`
// has instances that end before their handler runs. `ts_mapped_tasks_loop` maps tasks inside the body of a
// task loop. `ts_mapped_tasks_stub`, a Python Dag, maps `@task.stub` tasks; its handlers are in
// `mapped-stubs.ts`.

import {
  Dag,
  getClient,
  getContext,
  getLoop,
  SkipError,
  type LoopDecision,
  type XComSequence,
} from "@apache-airflow/ts-sdk";

export const mappedDag = new Dag("ts_mapped_tasks", {
  catchup: false,
  tags: ["typescript", "mapping"],
  queue: "typescript",
});

const files = mappedDag.task("list_files", async (): Promise<string[]> => [" a.csv", "bb.csv "]);
const otherFiles = mappedDag.task("list_other_files", async (): Promise<string[]> => ["c.csv"]);
const sizes = mappedDag.task("list_sizes", async (): Promise<number[]> => [10]);
const trim = (path: string) => path.trim();

const measured = mappedDag
  .task("measure", async ({ path, bucket }: { path: string; bucket: string }) => {
    await getClient().setRenderedMapIndex(path);
    return path.length + bucket.length;
  })
  .partial({ bucket: "raw" })
  .expand({ path: files.map(trim) });

mappedDag
  .task("picky", async ({ path }: { path: string }) => path)
  .expand({
    path: files.concat(otherFiles).map((path) => {
      if (path === "c.csv") throw new SkipError("c.csv is not wanted");
      return path.trim();
    }),
  });

mappedDag
  .task(
    "grid",
    async ({ x, y }: { x: number; y: string }) => `${y}${x}/${getContext().expandedTiCount}`,
  )
  .expand({ x: [1, 2], y: ["a", "b"] });

mappedDag
  .task("tag", async ({ entry }: { entry: [string, string] }) => entry.join("="))
  .expand({ entry: { env: "prod", team: "data" } });

mappedDag
  .task(
    "pair",
    async ({ p }: { p: [string | null, number | null] }) => `${p[0]?.trim()}:${String(p[1])}`,
  )
  .expand({ p: files.zip(sizes, { padding: null }) });

mappedDag
  .task("sized", async ({ path, min = 5 }: { path: string; min?: number }) => path.length >= min)
  .expandKwargs([{ path: "a.csv" }, { path: "bb.csv", min: 10 }]);

mappedDag
  .task("locate", async ({ path, bucket }: { path: string; bucket: string }) => `${bucket}/${path}`)
  .partial({ bucket: "raw" })
  .expandKwargs(files.map((path) => ({ path: path.trim() })));

mappedDag.task("audit", async ({ size }: { size: number }) => size * 2).expand({ size: measured });

mappedDag.task("unmapped_context", async () => {
  await getClient().setRenderedMapIndex("solo");
  return String(getContext().expandedTiCount);
});

const nulls = mappedDag.task("nulls", async (): Promise<(string | null)[]> => ["x", null, "y"]);
mappedDag.task("show_null", async ({ v }: { v: string | null }) => String(v)).expand({ v: nulls });

mappedDag.task(
  "summarize",
  async ({ sizes: all }: { sizes: XComSequence<number> }) => {
    const values: number[] = [];
    for await (const size of all) values.push(size);
    return {
      count: await all.length(),
      total: values.reduce((a, b) => a + b, 0),
      last: await all.at(-1),
    };
  },
  { sizes: measured },
);

// Instances that end before their handler runs: a `map` function that throws, a dict that sets what
// `partial` already set, a `map` function that returns a promise, and items that are not dicts.
export const mappedFailuresDag = new Dag("ts_mapped_tasks_failures", {
  catchup: false,
  tags: ["typescript", "mapping"],
  queue: "typescript",
});

const numbers = mappedFailuresDag.task("numbers", async (): Promise<number[]> => [1, 2]);

mappedFailuresDag
  .task("boom", async ({ n }: { n: number }) => n, undefined, { retries: 1, retryDelay: 1 })
  .expand({
    n: numbers.map((n) => {
      if (n === 2) throw new Error("bad element 2");
      return n;
    }),
  });

mappedFailuresDag
  .task(
    "conflict",
    async ({ bucket, n }: { bucket: string; n: number }) => `${bucket}${n}`,
    undefined,
    { retries: 2, retryDelay: 1 },
  )
  .partial({ bucket: "raw" })
  .expandKwargs(numbers.map((n) => ({ bucket: "other", n })));

mappedFailuresDag
  .task("async_map", async ({ n }: { n: number }) => n, undefined, { retries: 2, retryDelay: 1 })
  .expand({ n: numbers.map(((n: number) => Promise.resolve(n)) as never) });

// The compiler refuses numbers as `expandKwargs` items, so the cast lets the sidecar report them.
mappedFailuresDag
  .task("bad_items", async ({ n }: { n: number }) => n, undefined, { retries: 1, retryDelay: 1 })
  .expandKwargs(numbers as never);

// A mapped task in a loop body expands once per iteration. `rounds` runs three times, and `collect`
// reads every instance of every iteration, ordered by iteration and then map index. `grow` ends in
// a mapped task, so its gate and `getPrevious()` read an iteration's instances as a sequence.
export const mappedLoopDag = new Dag("ts_mapped_tasks_loop", {
  catchup: false,
  tags: ["typescript", "mapping", "loop"],
  queue: "typescript",
});

const rounds = mappedLoopDag.taskGroup("rounds");
const produce = rounds.task("produce", async (): Promise<number[]> => {
  const { index } = await getLoop();
  return [index, index * 10];
});
const double = rounds.task("double", async ({ n }: { n: number }) => n * 2).expand({ n: produce });
const everyRound = rounds.loop({ maxIterations: 3 });
mappedLoopDag.task(
  "collect",
  async ({ values }: { values: XComSequence<number> }) => ({
    count: await values.length(),
    values: await values.slice(),
  }),
  { values: everyRound.all(double) },
);

const grow = mappedLoopDag.taskGroup("grow");
const seeds = grow.task("seed", async (): Promise<number[]> => [1, 2]);
const step = grow
  .task("step", async ({ n }: { n: number }) => {
    const { index, getPrevious } = await getLoop();
    const previous = getPrevious<XComSequence<number>>();
    const base = previous === null ? 1 : await previous.at(-1);
    console.log(`iteration ${index} instance ${getContext().mapIndex}: ${base} * ${n + 1}`);
    return base * (n + 1);
  })
  .expand({ n: seeds });
async function bigEnough({ values }: { values: XComSequence<number> }): Promise<LoopDecision> {
  const last = await values.at(-1);
  return { stop: last >= 100, reason: `last instance ${last}` };
}
const growth = grow.loop(bigEnough, { values: step }, { maxIterations: 6 });
growth.after(everyRound);
mappedLoopDag.task(
  "history",
  async ({ values }: { values: XComSequence<number> }) => ({
    count: await values.length(),
    values: await values.slice(),
  }),
  { values: growth.all(step) },
);
