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
import { buildMappedRows, getMappedCellKey, summarizeMappedPages } from "./useMappedRows";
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
