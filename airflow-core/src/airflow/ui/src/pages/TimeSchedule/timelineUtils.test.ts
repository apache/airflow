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
  aggregateTimeScheduleItems,
  buildDayRowLayouts,
  getTimelineBarMinimumWidth,
  getVisualDurationWidth,
} from "./timelineUtils";
import type { TimelineRow } from "./types";

const row = {
  dag_display_name: "example_dag",
  dag_id: "example_dag",
  items: [
    {
      dag_display_name: "example_dag",
      dag_id: "example_dag",
      dag_run_id: "run-1",
      duration_ms: 60_000,
      end_date: "2024-01-01T00:01:00Z",
      runIds: ["run-1"],
      start_date: "2024-01-01T00:00:00Z",
      state: "success",
    },
    {
      dag_display_name: "example_dag",
      dag_id: "example_dag",
      dag_run_id: "run-2",
      duration_ms: 60_000,
      end_date: "2024-01-01T00:02:00Z",
      runIds: ["run-2"],
      start_date: "2024-01-01T00:01:00Z",
      state: "success",
    },
  ] as const,
} satisfies TimelineRow;

describe("Time Schedule timeline layout", () => {
  it("keeps consecutive minute-long bars in the same lane when their time ranges do not overlap", () => {
    const [layout] = buildDayRowLayouts({
      rows: [row],
      selectedTimezone: "UTC",
      timelineWidth: 86_400,
    });

    expect(layout?.items.map(({ lane }) => lane)).toEqual([0, 0]);
  });

  it.each([60_000, 30 * 60_000, 60 * 60_000])("uses time-proportional width for %s ms", (durationMs) => {
    expect(getVisualDurationWidth(durationMs, "en")).toBe(
      `max(${getTimelineBarMinimumWidth(durationMs, "en")}px, ${(durationMs / 86_400_000) * 100}%)`,
    );
  });

  it.each([
    [50_000, 48],
    [6 * 60_000 + 10_000, 38],
    [50 * 60_000 + 10_000, 48],
    [3_600_000 + 2 * 60_000 + 10_000, 68],
  ])("reserves only the compact label and icon width for %s ms", (durationMs, width) => {
    expect(getTimelineBarMinimumWidth(durationMs, "en")).toBe(width);
  });

  it("uses the label minimum width for lane placement", () => {
    const [layout] = buildDayRowLayouts({
      locale: "en",
      rows: [row],
      selectedTimezone: "UTC",
      timelineWidth: 1440,
    });

    expect(layout?.items.map(({ lane }) => lane)).toEqual([0, 1]);
  });

  it("separates overlapping hour-long runs by their full duration", () => {
    const [layout] = buildDayRowLayouts({
      rows: [{ ...row, items: row.items.map((item) => ({ ...item, duration_ms: 3_600_000 })) }],
      selectedTimezone: "UTC",
      timelineWidth: 1440,
    });

    expect(layout?.items.map(({ lane }) => lane)).toEqual([0, 1]);
  });
});

describe("Time Schedule aggregation", () => {
  const runs = [
    {
      ...row.items[0],
      duration_ms: 600_000,
      end_date: "2024-01-02T00:05:00Z",
      start_date: "2024-01-01T23:55:00Z",
    },
    {
      ...row.items[1],
      duration_ms: 120_000,
      end_date: "2024-01-02T23:47:00Z",
      start_date: "2024-01-02T23:45:00Z",
    },
  ] as const;
  const options = {
    aggregationMode: "mean",
    selectedTimezone: "UTC",
    timeScale: 60,
    viewMode: "day",
  } as const;

  it.each([
    ["mean", "2024-01-01T23:50:00.000Z", 360_000],
    ["max", "2024-01-01T23:45:00.000Z", 1_200_000],
    ["min", "2024-01-02T23:45:00Z", 120_000],
  ] as const)("aggregates %s across midnight", (aggregationMode, startDate, duration) => {
    expect(aggregateTimeScheduleItems(runs, { ...options, aggregationMode })).toMatchObject([
      { duration_ms: duration, runIds: ["run-1", "run-2"], start_date: startDate },
    ]);
  });

  it("splits by local weekday, zoom and state", () => {
    expect(aggregateTimeScheduleItems(runs, { ...options, viewMode: "week" })).toHaveLength(2);
    expect(aggregateTimeScheduleItems(runs, { ...options, timeScale: 10 })).toHaveLength(2);
    expect(aggregateTimeScheduleItems([...runs, { ...runs[0], state: "failed" }], options)).toHaveLength(2);
  });
});
