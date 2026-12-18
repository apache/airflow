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

import { estimateDagCompletion, getTaskMedians, withRunningMedians, estimatePendingTasks } from "./medians";
import { type GanttDataItem, computeGanttTimeRangeMs } from "./utils";

const applyMedians = (params: Parameters<typeof getTaskMedians>[0]) =>
  withRunningMedians(params.items, getTaskMedians(params));

describe("running task medians", () => {
  const runs = [0, 1, 2, 3, 4, 5].map((index) => ({
    dag_id: "demo",
    run_after: new Date(index * 10_000).toISOString(),
    run_id: String(index),
    state: "running" as const,
  }));
  const items: Array<GanttDataItem> = [{ state: "running", taskId: "load", x: [40_000, 43_000], y: "load" }];
  const history = new Map(
    runs.map((run, index) => [
      run.run_id,
      {
        dag_id: "demo",
        run_id: run.run_id,
        task_instances: [
          {
            child_states: null,
            max_end_date: new Date(
              index * 10_000 + ([7000, 1000, 5000, 9000, 2000, 2000][index] ?? 0),
            ).toISOString(),
            min_start_date: run.run_after,
            state: index === 1 ? ("failed" as const) : ("success" as const),
            task_display_name: "load",
            task_id: "load",
          },
        ],
      },
    ]),
  );

  it("uses only earlier successful executions and extends the axis without changing the actual bar", () => {
    const result = applyMedians({ history, items, runs, selectedRun: runs[4] });

    expect(result[0]?.medianMs).toBe(7000);
    expect(result[0]?.x).toEqual([40_000, 43_000]);
    expect(computeGanttTimeRangeMs({ ganttItems: result, selectedTimezone: "UTC" }).maxMs).toBeGreaterThan(
      47_000,
    );
  });
  it("uses up to three recent successes in Grid without requiring a full sample", () => {
    for (const [index, expected] of [undefined, 7000, 7000, 6000, 7000, 5000].entries()) {
      expect(applyMedians({ history, items, runs, selectedRun: runs[index] })[0]?.medianMs).toBe(expected);
    }
  });
  it.each([
    { isGroup: true },
    { isMapped: true },
    { mapIndex: 2 },
    { loopIteration: { iteration: 2, loop_id: "refine" } },
  ])("keeps actual timing without applying a regular task estimate to %o", (metadata) => {
    const rows = items.map((item) => ({ ...item, ...metadata }));

    expect(applyMedians({ history, items: rows, runs, selectedRun: runs[4] })).toEqual(rows);
  });
});

describe("pending tasks", () => {
  const pending = new Set(["publish", "refresh", "notify"]);
  const edges = [
    { source_id: "load", target_id: "publish" },
    { source_id: "load", target_id: "refresh" },
    { source_id: "publish", target_id: "notify" },
    { source_id: "refresh", target_id: "notify" },
  ];
  const medians = new Map([
    ["notify", 45],
    ["publish", 120],
    ["refresh", 70],
  ]);
  const items: Array<GanttDataItem> = [
    { medianMs: 100, state: "running", taskId: "load", x: [0, 80], y: "load" },
  ];

  it("starts parallel tasks together and waits for both at a join", () => {
    const result = estimatePendingTasks({ edges, items, medians, now: 80, pending });

    expect(result.get("publish")).toEqual({ end: 220, start: 100 });
    expect(result.get("refresh")).toEqual({ end: 170, start: 100 });
    expect(result.get("notify")).toEqual({ end: 265, start: 220 });
  });
  it("does not project into the past or through missing history", () => {
    const result = estimatePendingTasks({
      edges,
      items,
      medians: new Map([
        ["notify", 45],
        ["refresh", 70],
      ]),
      now: 130,
      pending,
    });

    expect(result.get("refresh")).toEqual({ end: 200, start: 130 });
    expect(result.has("notify")).toBe(false);
  });
  it("keeps the previous attempts and waits for a retry before projecting downstream", () => {
    const attempts: Array<GanttDataItem> = [
      { state: "failed", taskId: "load", x: [0, 20], y: "load" },
      { state: "failed", taskId: "load", x: [40, 60], y: "load" },
    ];
    const tasks = [
      { state: "up_for_retry" as const, task_id: "load" },
      { state: null, task_id: "notify" },
    ];
    const estimates = estimatePendingTasks({
      edges,
      items: attempts,
      medians: new Map([...medians, ["load", 100]]),
      now: 80,
      pending: new Set([...pending, "load"]),
      retries: new Map([["load", 300]]),
    });

    expect(estimates.get("load")).toEqual({ end: 400, retryAt: 300, start: 300, waitFrom: 60 });
    expect(estimateDagCompletion({ estimates, items: attempts, now: 80, tasks })).toBe(565);
    expect(
      estimateDagCompletion({
        estimates,
        items: attempts,
        now: 80,
        tasks: [{ state: "failed", task_id: "load" }],
      }),
    ).toBeNull();
  });
  it("keeps failed projections separate from a real retry and marks downstream work", () => {
    const result = estimatePendingTasks({
      edges,
      failed: new Set(["load"]),
      items: [
        { state: "failed", taskId: "load", x: [0, 20], y: "load" },
        { state: "failed", taskId: "load", x: [40, 60], y: "load" },
      ],
      medians: new Map([...medians, ["load", 100]]),
      now: 80,
      pending,
    });

    expect(result.get("load")).toEqual({ blocked: true, end: 140, start: 60 });
    expect(result.get("notify")).toMatchObject({ blocked: true, start: 260 });
  });
  it("leaves a blocked or circular branch blank", () => {
    expect(estimatePendingTasks({ edges, items: [], medians, now: 80, pending }).size).toBe(0);
    expect(
      estimatePendingTasks({
        edges: [...edges, { source_id: "notify", target_id: "publish" }],
        items,
        medians,
        now: 80,
        pending,
      }).has("notify"),
    ).toBe(false);
  });
});

describe("Dag completion", () => {
  const estimates = new Map([
    ["notify", { end: 285, start: 240 }],
    ["publish", { end: 240, start: 120 }],
    ["refresh", { end: 170, start: 100 }],
  ]);
  const items: Array<GanttDataItem> = [
    { medianMs: 120, state: "running", taskId: "load", x: [0, 80], y: "load" },
  ];
  const tasks = [
    { state: "running" as const, task_id: "load" },
    { state: "success" as const, task_id: "start" },
    ...[...estimates.keys()].map((id) => ({ state: null, task_id: id })),
  ];

  it("uses the last projected finish across overlapping branches", () => {
    expect(estimateDagCompletion({ estimates, items, now: 80, tasks })).toBe(285);
  });
  it("includes an independent running task finishing after the last projected task", () => {
    expect(
      estimateDagCompletion({
        estimates,
        items: items.map((item) => ({ ...item, medianMs: 310 })),
        now: 80,
        tasks,
      }),
    ).toBe(310);
  });
  it("does not present a partial schedule as a full estimate", () => {
    expect(
      estimateDagCompletion({
        estimates,
        items,
        now: 80,
        tasks: [...tasks, { state: "queued", task_id: "missing" }],
      }),
    ).toBeNull();
    expect(estimateDagCompletion({ estimates, items: [], now: 80, tasks })).toBeNull();
  });
  it("does not show an elapsed estimate as a future finish", () => {
    expect(estimateDagCompletion({ estimates, items, now: 310, tasks })).toBeNull();
  });
});
