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

import type { GridTISummaries, LightGridTaskInstanceSummary } from "openapi/requests/types.gen";

import {
  collectGroupLeafIds,
  type GridTask,
  estimateTaskNameColumnWidthPx,
  findGroupAncestorIds,
  findUnexpandedMappedTaskIds,
  flattenGraphNodes,
  isMapRowListedFor,
  isTaskRowSelected,
} from "./utils";

const baseNode = {
  id: "t1",
  is_mapped: false,
  label: "task_a",
} as const;

describe("estimateTaskNameColumnWidthPx", () => {
  it("returns the layout minimum when there are no nodes", () => {
    expect(estimateTaskNameColumnWidthPx([])).toBe(200);
  });

  it("returns at least the layout minimum for a short label", () => {
    const nodes: Array<GridTask> = [{ ...baseNode, depth: 0, label: "a" }];

    expect(estimateTaskNameColumnWidthPx(nodes)).toBe(200);
  });

  it("caps the width so a long label cannot push the Gantt out of view", () => {
    const nodes: Array<GridTask> = [{ ...baseNode, depth: 1, label: "s3://bucket/".repeat(20) }];

    expect(estimateTaskNameColumnWidthPx(nodes)).toBe(360);
  });

  it("increases width for longer labels, depth, group chevron, and mapped hint", () => {
    const plain: Array<GridTask> = [{ ...baseNode, depth: 0, id: "a", label: "x".repeat(40) }];
    const deep: Array<GridTask> = [{ ...baseNode, depth: 4, id: "b", label: "x".repeat(40) }];
    const group: Array<GridTask> = [{ ...baseNode, depth: 0, id: "c", isGroup: true, label: "x".repeat(40) }];
    const mapped: Array<GridTask> = [
      { ...baseNode, depth: 0, id: "d", is_mapped: true, label: "x".repeat(40) },
    ];

    const wPlain = estimateTaskNameColumnWidthPx(plain);
    const wDeep = estimateTaskNameColumnWidthPx(deep);
    const wGroup = estimateTaskNameColumnWidthPx(group);
    const wMapped = estimateTaskNameColumnWidthPx(mapped);

    expect(wDeep).toBeGreaterThan(wPlain);
    expect(wGroup).toBeGreaterThan(wPlain);
    expect(wMapped).toBeGreaterThan(wPlain);
  });
});

describe("flattenGraphNodes", () => {
  it("collects mapped tasks apart from mapped groups, at any depth", () => {
    const { allGroupIds, allMappedTaskIds } = flattenGraphNodes([
      {
        children: [{ id: "grp.load", is_mapped: true, label: "load", type: "task" }],
        id: "grp",
        label: "grp",
        type: "task",
      },
      { children: [], id: "mapped_grp", is_mapped: true, label: "mapped_grp", type: "task" },
      { id: "load", is_mapped: true, label: "load", type: "task" },
      { id: "plain", is_mapped: false, label: "plain", type: "task" },
    ]);

    expect(allGroupIds).toEqual(["grp", "mapped_grp"]);
    expect(allMappedTaskIds).toEqual(["grp.load", "load"]);
  });
});

describe("mapped task row selection", () => {
  const parent: GridTask = {
    ...baseNode,
    depth: 0,
    id: "load",
    is_mapped: true,
    isMappedOpen: true,
    mapPage: 1,
  };
  const row: GridTask = { ...baseNode, depth: 1, id: "load::12", mapIndex: 12, mapParent: "load" };

  it("hands the selection to the map index row while its page is listed", () => {
    expect(isMapRowListedFor(parent, "12")).toBe(true);
    expect(isTaskRowSelected(parent, { mapIndex: "12", taskId: "load" })).toBe(false);
    expect(isTaskRowSelected(row, { mapIndex: "12", taskId: "load" })).toBe(true);
  });

  it.each([
    { mapIndex: "3", name: "another page" },
    { mapIndex: undefined, name: "no map index" },
  ])("keeps the selection on the mapped task for $name", ({ mapIndex }) => {
    expect(isMapRowListedFor(parent, mapIndex)).toBe(false);
    expect(isTaskRowSelected(parent, { mapIndex, taskId: "load" })).toBe(true);
    expect(isTaskRowSelected(row, { mapIndex, taskId: "load" })).toBe(false);
  });

  it("selects a collapsed mapped task and a group by their own ids", () => {
    expect(
      isTaskRowSelected({ ...parent, isMappedOpen: undefined }, { mapIndex: "12", taskId: "load" }),
    ).toBe(true);
    expect(isTaskRowSelected({ ...baseNode, depth: 0, id: "grp", isGroup: true }, { groupId: "grp" })).toBe(
      true,
    );
  });
});

describe("findGroupAncestorIds", () => {
  const nodes = [
    {
      children: [
        { id: "load", label: "load" },
        { children: [{ id: "check", label: "check" }], id: "ingest.quality", label: "quality" },
      ],
      id: "ingest",
      label: "ingest",
    },
    { id: "done", label: "done" },
  ] as unknown as Parameters<typeof findGroupAncestorIds>[0];

  it.each([
    { expected: ["ingest", "ingest.quality"], id: "check" },
    { expected: ["ingest"], id: "load" },
    { expected: [], id: "done" },
    { expected: [], id: "missing" },
  ])("returns $expected for $id", ({ expected, id }) => {
    expect(findGroupAncestorIds(nodes, id)).toEqual(expected);
  });
});

const summaryOf = (counts: Record<string, number | null>) =>
  ({
    task_instances: Object.entries(counts).map(
      ([taskId, count]) => ({ mapped_count: count, task_id: taskId }) as LightGridTaskInstanceSummary,
    ),
  }) as GridTISummaries;

describe("findUnexpandedMappedTaskIds", () => {
  it("keeps mapped tasks that no loaded run has expanded", () => {
    const summaries = [
      summaryOf({ extract: 0, load: 0, plain: null }),
      summaryOf({ extract: 0, load: 4, plain: null }),
    ];

    expect([...findUnexpandedMappedTaskIds(summaries)]).toEqual(["extract"]);
  });

  it("leaves out mapped tasks before any run reports them", () => {
    expect(findUnexpandedMappedTaskIds([]).size).toBe(0);
  });
});

describe("collectGroupLeafIds", () => {
  it("lists the tasks inside every task group, at any depth, in structure order", () => {
    const leafIds = collectGroupLeafIds([
      { id: "start", is_mapped: false, label: "start" },
      {
        children: [
          { id: "maintain.expire", is_mapped: true, label: "expire" },
          {
            children: [{ id: "maintain.checks.rows", is_mapped: true, label: "rows" }],
            id: "maintain.checks",
            is_mapped: true,
            label: "checks",
          },
          { id: "maintain.optimize", is_mapped: true, label: "optimize" },
        ],
        id: "maintain",
        is_mapped: true,
        label: "maintain",
      },
    ]);

    expect([...leafIds]).toEqual([
      ["maintain.checks", ["maintain.checks.rows"]],
      ["maintain", ["maintain.expire", "maintain.checks.rows", "maintain.optimize"]],
    ]);
  });

  it("is empty without a structure", () => {
    expect(collectGroupLeafIds(undefined).size).toBe(0);
  });
});
