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

import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import type { MappedPageResult } from "src/queries/useMappedTaskInstances";

import { MAPPED_PAGE_SIZE } from "./constants";
import {
  buildMappedRows,
  getMappedCellKey,
  getMappedGroupState,
  getMappedGroupTotal,
  summarizeMappedPages,
} from "./useMappedRows";
import type { GridTask } from "./utils";

const plain: GridTask = { depth: 0, id: "plain", is_mapped: false, label: "plain" };
const mapped: GridTask = { depth: 1, id: "load", is_mapped: true, label: "load" };
const group: GridTask = { depth: 0, id: "grp", is_mapped: true, isGroup: true, label: "grp" };

const build = ({
  expandedTaskIds = ["load"],
  page = 0,
  renderedLabels = new Map<string, string>(),
  total,
}: {
  expandedTaskIds?: Array<string>;
  page?: number;
  renderedLabels?: Map<string, string>;
  total: number;
}) =>
  buildMappedRows({
    expandedTaskIds,
    flatNodes: [plain, mapped, group],
    getPage: () => page,
    renderedLabels,
    totals: new Map([["load", total]]),
  });

describe("buildMappedRows", () => {
  it("leaves collapsed mapped tasks, groups and plain tasks alone", () => {
    expect(build({ expandedTaskIds: [], total: 25 })).toEqual([plain, mapped, group]);
    expect(build({ expandedTaskIds: ["grp"], total: 25 })).toEqual([plain, mapped, group]);
  });

  it("lists a row per map index under the expanded task, one level deeper", () => {
    const rows = build({ total: 3 });

    expect(rows.map((row) => row.id)).toEqual(["plain", "load", "load::0", "load::1", "load::2", "grp"]);
    expect(rows[1]).toMatchObject({
      id: "load",
      is_mapped: true,
      isMappedOpen: true,
      mapPage: 0,
      mapPageCount: 1,
    });
    expect(rows[2]).toMatchObject({
      depth: 2,
      is_mapped: false,
      label: "[0]",
      mapIndex: 0,
      mapParent: "load",
    });
  });

  it("lists one page of map indexes and counts the pages", () => {
    const rows = build({ page: 2, total: MAPPED_PAGE_SIZE * 2 + 4 });
    const mapIndexes = rows.flatMap((row) => (row.mapIndex === undefined ? [] : [row.mapIndex]));

    expect(mapIndexes).toEqual([20, 21, 22, 23]);
    expect(rows[1]).toMatchObject({ mapPage: 2, mapPageCount: 3 });
  });

  it("labels a row with its map index, then its rendered one when a run has it", () => {
    const rows = build({ renderedLabels: new Map([["load|1", "us-east"]]), total: 2 });

    expect(rows.filter((row) => row.mapParent !== undefined).map((row) => row.label)).toEqual([
      "[0]",
      "[1] us-east",
    ]);
  });

  it("lists no rows before the first page has loaded", () => {
    const rows = build({ total: 0 });

    expect(rows.map((row) => row.id)).toEqual(["plain", "load", "grp"]);
    expect(rows[1]).toMatchObject({ isMappedOpen: true, mapPageCount: 0 });
  });
});

const instance = (runId: string, mapIndex: number, rendered?: string) =>
  ({
    dag_run_id: runId,
    map_index: mapIndex,
    rendered_map_index: rendered ?? null,
    state: "success",
    task_id: "load",
  }) as unknown as TaskInstanceResponse;

describe("summarizeMappedPages", () => {
  it("keys cells by run and map index and takes the largest total across runs", () => {
    const results: Array<MappedPageResult> = [
      {
        data: { task_instances: [instance("run_1", 0, "a")], total_entries: 4 },
        isPlaceholderData: false,
        page: 0,
        runId: "run_1",
        taskId: "load",
      },
      {
        data: { task_instances: [instance("run_2", 0)], total_entries: 12 },
        isPlaceholderData: false,
        page: 0,
        runId: "run_2",
        taskId: "load",
      },
      { data: undefined, isPlaceholderData: false, page: 0, runId: "run_3", taskId: "load" },
    ];
    const { cells, renderedLabels, totals } = summarizeMappedPages(results);

    expect([...cells.keys()]).toEqual([
      getMappedCellKey("run_1", "load", 0),
      getMappedCellKey("run_2", "load", 0),
    ]);
    expect(totals.get("load")).toBe(12);
    expect([...renderedLabels]).toEqual([["load|0", "a"]]);
  });

  it("drops a rendered label that only repeats the map index", () => {
    const results: Array<MappedPageResult> = [
      {
        data: { task_instances: [instance("run_1", 7, "7")], total_entries: 8 },
        isPlaceholderData: false,
        page: 0,
        runId: "run_1",
        taskId: "load",
      },
    ];

    expect(summarizeMappedPages(results).renderedLabels.size).toBe(0);
  });
});

describe("buildMappedRows with a mapped task group", () => {
  // maintain (mapped group) > expire, optimize, checks (group) > rows_check
  const maintain: GridTask = {
    depth: 0,
    id: "maintain",
    is_mapped: true,
    isGroup: true,
    isOpen: true,
    label: "maintain",
  };
  const expire: GridTask = { depth: 1, id: "maintain.expire", is_mapped: true, label: "expire" };
  const optimize: GridTask = { depth: 1, id: "maintain.optimize", is_mapped: true, label: "optimize" };
  const checks: GridTask = {
    depth: 1,
    id: "maintain.checks",
    is_mapped: true,
    isGroup: true,
    isOpen: true,
    label: "checks",
  };
  const rowsCheck: GridTask = {
    depth: 2,
    id: "maintain.checks.rows_check",
    is_mapped: true,
    label: "rows_check",
  };
  const after: GridTask = { depth: 0, id: "after", is_mapped: false, label: "after" };
  const leafIds = ["maintain.expire", "maintain.optimize", "maintain.checks.rows_check"];
  const groupLeafIds = new Map([
    ["maintain.checks", ["maintain.checks.rows_check"]],
    ["maintain", leafIds],
  ]);

  const buildGroup = ({
    expandedTaskIds = [],
    flatNodes = [maintain, expire, optimize, checks, rowsCheck, after],
    page = 0,
    renderedLabels = new Map<string, string>(),
    total = 2,
    withLeafIds = true,
  }: {
    expandedTaskIds?: Array<string>;
    flatNodes?: Array<GridTask>;
    page?: number;
    renderedLabels?: Map<string, string>;
    total?: number;
    withLeafIds?: boolean;
  } = {}) =>
    buildMappedRows({
      expandedTaskIds,
      flatNodes,
      getPage: () => page,
      groupLeafIds: withLeafIds ? groupLeafIds : undefined,
      renderedLabels,
      totals: new Map(leafIds.map((taskId) => [taskId, total])),
    });

  it("lists the group's rows under each map index", () => {
    expect(buildGroup().map((row) => row.id)).toEqual([
      "maintain",
      "maintain::0",
      "maintain.expire::0",
      "maintain.optimize::0",
      "maintain.checks::0",
      "maintain.checks.rows_check::0",
      "maintain::1",
      "maintain.expire::1",
      "maintain.optimize::1",
      "maintain.checks::1",
      "maintain.checks.rows_check::1",
      "after",
    ]);
  });

  it("marks the group as listed by map index and counts its pages", () => {
    expect(buildGroup({ total: MAPPED_PAGE_SIZE + 1 })[0]).toMatchObject({
      id: "maintain",
      isMappedOpen: true,
      mapPage: 0,
      mapPageCount: 2,
    });
  });

  it("heads each map index with a row that sums up all the group's tasks there", () => {
    expect(buildGroup()[1]).toMatchObject({
      depth: 1,
      is_mapped: false,
      isGroup: false,
      label: "[0]",
      mapGroupLeafIds: leafIds,
      mapIndex: 0,
      mapSourceId: "maintain",
    });
  });

  it("points each task row at the task's instance at that map index", () => {
    expect(buildGroup()[3]).toMatchObject({
      depth: 2,
      is_mapped: false,
      label: "optimize",
      mapIndex: 0,
      mapParent: "maintain.optimize",
    });
  });

  it("keeps a task group inside the mapped group as a heading over its own tasks", () => {
    const rows = buildGroup();

    expect(rows[4]).toMatchObject({
      depth: 2,
      isGroup: false,
      isOpen: true,
      label: "checks",
      mapGroupLeafIds: ["maintain.checks.rows_check"],
      mapIndex: 0,
      mapSourceId: "maintain.checks",
    });
    expect(rows[4]?.mapParent).toBeUndefined();
    expect(rows[5]).toMatchObject({ depth: 3, mapIndex: 0, mapParent: "maintain.checks.rows_check" });
  });

  it("labels a map index with the first label any of the group's tasks rendered", () => {
    const rows = buildGroup({
      renderedLabels: new Map([
        ["maintain.checks.rows_check|1", "other"],
        ["maintain.optimize|1", "cdm.orders"],
      ]),
    });

    expect(rows.filter((row) => row.mapSourceId === "maintain").map((row) => row.label)).toEqual([
      "[0]",
      "[1] cdm.orders",
    ]);
  });

  it("lists one page of map indexes", () => {
    const rows = buildGroup({ page: 1, total: MAPPED_PAGE_SIZE + 2 });

    expect(rows.filter((row) => row.mapSourceId === "maintain").map((row) => row.mapIndex)).toEqual([
      MAPPED_PAGE_SIZE,
      MAPPED_PAGE_SIZE + 1,
    ]);
  });

  it("does not also list the map indexes of an expanded task inside the group", () => {
    const rows = buildGroup({ expandedTaskIds: ["maintain.optimize"] });

    expect(rows.filter((row) => row.mapParent === "maintain.optimize").map((row) => row.id)).toEqual([
      "maintain.optimize::0",
      "maintain.optimize::1",
    ]);
  });

  it("shows the group's tasks as before until a run has expanded it", () => {
    const flatNodes = [maintain, expire, optimize, checks, rowsCheck, after];

    expect(buildGroup({ flatNodes, total: 0 })).toEqual(flatNodes);
  });

  it("leaves a closed group, and any group when the structure is not known", () => {
    const closed = { ...maintain, isOpen: false };

    expect(buildGroup({ flatNodes: [closed, after] })).toEqual([closed, after]);
    expect(buildGroup({ withLeafIds: false }).map((row) => row.id)).toEqual([
      "maintain",
      "maintain.expire",
      "maintain.optimize",
      "maintain.checks",
      "maintain.checks.rows_check",
      "after",
    ]);
  });

  it("leaves an open group that is not mapped", () => {
    const plainGroup = { ...maintain, is_mapped: false };
    const flatNodes = [plainGroup, { ...expire, is_mapped: false }, after];

    expect(buildGroup({ flatNodes })).toEqual(flatNodes);
  });
});

describe("getMappedGroupTotal", () => {
  it("takes the most map indexes any of the tasks has", () => {
    expect(
      getMappedGroupTotal(
        ["a", "b", "c"],
        new Map([
          ["a", 3],
          ["b", 5],
        ]),
      ),
    ).toBe(5);
    expect(getMappedGroupTotal([], new Map())).toBe(0);
  });
});

const cell = (
  { mapIndex, runId = "run_1", taskId }: { mapIndex: number; runId?: string; taskId: string },
  state: string | null,
) =>
  [
    getMappedCellKey(runId, taskId, mapIndex),
    { dag_run_id: runId, map_index: mapIndex, state, task_id: taskId } as unknown as TaskInstanceResponse,
  ] as const;

const stateOf = (cells: Array<ReturnType<typeof cell>>, mapIndex = 0) =>
  getMappedGroupState({ cells: new Map(cells), mapIndex, runId: "run_1", taskIds: ["a", "b", "c"] });

describe("getMappedGroupState", () => {
  it("takes the most urgent state of the tasks at that map index", () => {
    expect(
      stateOf([
        cell({ mapIndex: 0, taskId: "a" }, "success"),
        cell({ mapIndex: 0, taskId: "b" }, "failed"),
        cell({ mapIndex: 0, taskId: "c" }, "upstream_failed"),
      ]),
    ).toBe("failed");
    expect(
      stateOf([cell({ mapIndex: 0, taskId: "a" }, "success"), cell({ mapIndex: 0, taskId: "b" }, "running")]),
    ).toBe("running");
    expect(
      stateOf([cell({ mapIndex: 0, taskId: "a" }, "success"), cell({ mapIndex: 0, taskId: "b" }, "skipped")]),
    ).toBe("success");
  });

  it("ranks an instance with no state yet after scheduled and before success", () => {
    expect(
      stateOf([cell({ mapIndex: 0, taskId: "a" }, "success"), cell({ mapIndex: 0, taskId: "b" }, null)]),
    ).toBeNull();
    expect(
      stateOf([cell({ mapIndex: 0, taskId: "a" }, "scheduled"), cell({ mapIndex: 0, taskId: "b" }, null)]),
    ).toBe("scheduled");
  });

  it("looks only at that map index and run", () => {
    expect(
      stateOf([
        cell({ mapIndex: 0, taskId: "a" }, "success"),
        cell({ mapIndex: 1, taskId: "b" }, "failed"),
        cell({ mapIndex: 0, runId: "run_2", taskId: "c" }, "failed"),
      ]),
    ).toBe("success");
  });

  it("has no state while none of the instances is loaded", () => {
    expect(stateOf([cell({ mapIndex: 1, taskId: "a" }, "failed")])).toBeUndefined();
    expect(
      getMappedGroupState({ cells: undefined, mapIndex: 0, runId: "run_1", taskIds: ["a"] }),
    ).toBeUndefined();
  });
});
