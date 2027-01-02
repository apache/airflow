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
import { renderHook } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import type { GridNodeResponse } from "openapi/requests/types.gen";

import { useMappedExpansion } from "src/hooks/useMappedExpansion";
import { useMappedTaskInstances } from "src/queries/useMappedTaskInstances";

import { useMappedRows } from "./useMappedRows";
import type { GridTask } from "./utils";

vi.mock("src/hooks/useMappedExpansion", () => ({
  useClampMappedPages: vi.fn(),
  useMappedExpansion: vi.fn(),
}));
vi.mock("src/queries/useMappedTaskInstances", () => ({ useMappedTaskInstances: vi.fn(() => []) }));

const structure: Array<GridNodeResponse> = [
  { id: "load", is_mapped: true, label: "load" },
  {
    children: [
      { id: "maintain.expire", is_mapped: true, label: "expire" },
      { id: "maintain.optimize", is_mapped: true, label: "optimize" },
    ],
    id: "maintain",
    is_mapped: true,
    label: "maintain",
  },
];
const load: GridTask = { depth: 0, id: "load", is_mapped: true, label: "load" };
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

const requestsFor = ({
  flatNodes,
  withStructure = true,
}: {
  flatNodes: Array<GridTask>;
  withStructure?: boolean;
}) => {
  renderHook(() =>
    useMappedRows({
      dagId: "dag",
      flatNodes,
      runs: [{ run_id: "run_1", state: "success" }],
      structure: withStructure ? structure : undefined,
    }),
  );

  return vi.mocked(useMappedTaskInstances).mock.lastCall?.[0].requests;
};

describe("useMappedRows", () => {
  beforeEach(() => {
    vi.mocked(useMappedTaskInstances).mockClear();
    vi.mocked(useMappedExpansion).mockReturnValue({
      // Every mapped task is expanded, as after "Expand all".
      expandedTaskIds: ["load", "maintain.expire", "maintain.optimize"],
      getPage: (id: string) => ({ load: 3, maintain: 1 })[id] ?? 0,
      setPage: vi.fn(),
      toggle: vi.fn(),
    });
  });

  it("asks for every task of an open mapped group once, on the group's page", () => {
    expect(requestsFor({ flatNodes: [load, maintain, expire, optimize] })).toEqual([
      { page: 3, pageKey: "load", runId: "run_1", runState: "success", taskId: "load" },
      { page: 1, pageKey: "maintain", runId: "run_1", runState: "success", taskId: "maintain.expire" },
      { page: 1, pageKey: "maintain", runId: "run_1", runState: "success", taskId: "maintain.optimize" },
    ]);
  });

  it("asks for the group's tasks on their own pages without the structure", () => {
    expect(requestsFor({ flatNodes: [maintain, expire, optimize], withStructure: false })).toEqual([
      { page: 0, pageKey: "maintain.expire", runId: "run_1", runState: "success", taskId: "maintain.expire" },
      {
        page: 0,
        pageKey: "maintain.optimize",
        runId: "run_1",
        runState: "success",
        taskId: "maintain.optimize",
      },
    ]);
  });

  it("asks for nothing under a closed mapped group", () => {
    expect(requestsFor({ flatNodes: [{ ...maintain, isOpen: false }] })).toEqual([]);
  });
});
