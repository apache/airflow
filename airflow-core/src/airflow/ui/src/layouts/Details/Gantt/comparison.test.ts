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

import type { LightGridTaskInstanceSummary } from "openapi/requests";

import { comparisonSpans } from "./comparison";

const task = (id: string, start: number, end: number): LightGridTaskInstanceSummary => ({
  child_states: null,
  max_end_date: new Date(end).toISOString(),
  min_start_date: new Date(start).toISOString(),
  state: "success",
  task_display_name: id,
  task_id: id,
});
const node = { depth: 0, id: "load", is_mapped: false, label: "load" };
const selected = task("load", 15_000, 20_000);
const reference = task("load", 2000, 11_000);

describe("Gantt comparison", () => {
  it("keeps the reference duration when switching from task start to Dag start", () => {
    const rows = { nodes: [node], reference: [reference], selected: [selected] };

    expect(comparisonSpans({ ...rows, runOffset: undefined }).get("load")?.x).toEqual([15_000, 24_000]);
    expect(comparisonSpans({ ...rows, runOffset: 10_000 }).get("load")?.x).toEqual([12_000, 21_000]);
    expect(
      comparisonSpans({ ...rows, reference: [selected], runOffset: -10_000, selected: [reference] }).get(
        "load",
      )?.x,
    ).toEqual([5000, 10_000]);
  });
  it("uses the full elapsed interval of a collapsed group and excludes its hidden children", () => {
    const group = { ...node, isGroup: true };
    const children = { child_states: { success: 2 } };
    const spans = comparisonSpans({
      nodes: [group],
      reference: [{ ...reference, ...children }, task("child", 3000, 4000)],
      runOffset: undefined,
      selected: [{ ...selected, ...children }, task("child", 16_000, 17_000)],
    });

    expect([...spans.keys()]).toEqual(["load"]);
    expect(spans.get("load")).toMatchObject({ duration: 9000, selectedDuration: 5000 });
  });
  it.each(["selected", "reference", "both"])("flags failures in %s", (side) => {
    const rows = {
      nodes: [node],
      reference: [side === "selected" ? reference : { ...reference, state: "failed" as const }],
      selected: [side === "reference" ? selected : { ...selected, state: "failed" as const }],
    };

    expect(comparisonSpans({ ...rows, runOffset: undefined }).get("load")?.failure).toBe(side);
  });

  it("flags a failed child even when its group succeeded", () => {
    const spans = comparisonSpans({
      nodes: [{ ...node, isGroup: true }],
      reference: [{ ...reference, child_states: { failed: 1, success: 1 } }],
      runOffset: undefined,
      selected: [{ ...selected, child_states: { success: 2 } }],
    });

    expect(spans.get("load")?.failure).toBe("reference");
  });

  it.each([
    { task_id: "missing" },
    { max_end_date: null },
    { child_states: { success: 2 } },
    { loop_iterations_count: 2 },
    { max_end_date: reference.min_start_date },
  ])("skips an unmatched or incomplete interval %j", (overrides) => {
    expect(
      comparisonSpans({
        nodes: [node],
        reference: [{ ...reference, ...overrides }],
        runOffset: undefined,
        selected: [selected],
      }).size,
    ).toBe(0);
  });
});
