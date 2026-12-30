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

import { projectForecast } from "./medians";
import { type GanttDataItem, computeGanttTimeRangeMs } from "./utils";

const date = (milliseconds: number) => new Date(milliseconds).toISOString();
const forecast = {
  history_limit: 20,
  minimum_samples: 3,
  tasks: [
    { median_seconds: 10, task_id: "load", upstream_task_ids: [] },
    { median_seconds: 12, task_id: "publish", upstream_task_ids: ["load"] },
    { median_seconds: 7, task_id: "refresh", upstream_task_ids: ["load"] },
    { median_seconds: 4, task_id: "notify", upstream_task_ids: ["publish", "refresh"] },
  ],
};
const items: Array<GanttDataItem> = [{ state: "running", taskId: "load", x: [0, 8000], y: "load" }];
const attempt = { end_date: null, start_date: date(0), task_id: "load", try_number: 1 };
const waiting = ["publish", "refresh", "notify"].map((id) => ({ state: null, task_id: id }));
const params = {
  attempts: [attempt],
  forecast,
  items,
  now: 8000,
  summaries: [{ state: "running" as const, task_id: "load" }, ...waiting],
};

describe("Gantt forecast", () => {
  it("extends the axis without changing the actual bar", () => {
    const result = projectForecast(params);

    expect(result.items[0]?.medianMs).toBe(10_000);
    expect(result.items[0]?.x).toEqual([0, 8000]);
    expect(
      computeGanttTimeRangeMs({ ganttItems: result.items, selectedTimezone: "UTC" }).maxMs,
    ).toBeGreaterThan(10_000);
  });

  it("starts parallel tasks together and waits for both at a join", () => {
    const result = projectForecast(params);

    expect(result.estimates.get("publish")).toMatchObject({ end: 22_000, start: 10_000 });
    expect(result.estimates.get("refresh")).toMatchObject({ end: 17_000, start: 10_000 });
    expect(result.estimates.get("notify")).toMatchObject({ end: 26_000, start: 22_000 });
    expect(result.end).toBe(26_000);
  });

  it("updates the projected finish from live progress with the same history", () => {
    const result = projectForecast({
      ...params,
      summaries: [{ state: "success", task_id: "load" }, ...waiting],
    });

    expect(result.estimates.get("publish")?.start).toBe(8000);
    expect(result.end).toBe(24_000);
  });

  it("does not project through an overdue task", () => {
    const result = projectForecast({ ...params, now: 11_000 });

    expect(result.estimates.size).toBe(0);
    expect(result.end).toBeNull();
  });

  it("withholds the full estimate for missing history or missing live tasks", () => {
    const incomplete = forecast.tasks.map((task) =>
      task.task_id === "publish" ? { ...task, median_seconds: null } : task,
    );
    const result = projectForecast({ ...params, forecast: { ...forecast, tasks: incomplete } });

    expect(result.estimates.has("refresh")).toBe(true);
    expect(result.estimates.has("notify")).toBe(false);
    expect(result.end).toBeNull();
    expect(projectForecast({ ...params, summaries: params.summaries.slice(0, -1) }).end).toBeNull();
    expect(projectForecast({ ...params, forecast: undefined }).end).toBeNull();
  });

  it("waits for the scheduled retry after the last failed try", () => {
    const result = projectForecast({
      ...params,
      attempts: [
        { ...attempt, end_date: date(6000), start_date: date(4000), try_number: 2 },
        { ...attempt, end_date: date(2000) },
      ],
      summaries: [{ retry_at: date(30_000), state: "up_for_retry", task_id: "load" }, ...waiting],
    });

    expect(result.estimates.get("load")).toMatchObject({
      end: 40_000,
      retryAt: 30_000,
      start: 30_000,
      waitFrom: 6000,
    });
    expect(result.end).toBe(56_000);
  });

  it("distinguishes a blocked branch from a retry", () => {
    const result = projectForecast({
      ...params,
      attempts: [{ ...attempt, end_date: date(6000) }],
      summaries: [{ state: "failed", task_id: "load" }, ...waiting],
    });

    expect(result.estimates.get("load")).toEqual({ blocked: true, end: 10_000, start: 6000 });
    expect(result.estimates.get("notify")).toMatchObject({ blocked: true, start: 22_000 });
    expect(result.blocked).toBe(true);
    expect(result.end).toBeNull();
  });

  it.each([
    { isGroup: true },
    { isMapped: true },
    { mapIndex: 2 },
    { loopIteration: { iteration: 2, loop_id: "refine" } },
  ])("keeps actual timing without applying a regular task estimate to %o", (metadata) => {
    const rows = items.map((item) => ({ ...item, ...metadata }));

    expect(projectForecast({ ...params, items: rows }).items).toEqual(rows);
  });
});
