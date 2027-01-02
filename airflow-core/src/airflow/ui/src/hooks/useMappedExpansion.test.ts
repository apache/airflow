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
import { describe, expect, it, vi } from "vitest";

import { useGroups } from "src/context/groups";
import type { MappedPageResult } from "src/queries/useMappedTaskInstances";

import { useClampMappedPages } from "./useMappedExpansion";

vi.mock("src/context/groups", () => ({ useGroups: vi.fn() }));

const result = (runId: string, total: number | undefined, isPlaceholderData = false): MappedPageResult => ({
  data: total === undefined ? undefined : { task_instances: [], total_entries: total },
  isPlaceholderData,
  page: 2,
  runId,
  taskId: "load",
});

const renderOnPage = (page: number, results: Array<MappedPageResult>) => {
  const setMappedPage = vi.fn();

  vi.mocked(useGroups).mockReturnValue({
    mappedPages: { load: page },
    mappedTaskIds: ["load"],
    openGroupIds: ["load"],
    setMappedPage,
    toggleGroupId: vi.fn(),
  } as unknown as ReturnType<typeof useGroups>);
  renderHook(() => useClampMappedPages(results));

  return setMappedPage;
};

describe("useClampMappedPages", () => {
  it("moves a task past its last page back to it", () => {
    expect(renderOnPage(2, [result("run_1", 12)])).toHaveBeenCalledWith("load", 1);
  });

  it("uses the most map indexes any run has", () => {
    expect(renderOnPage(2, [result("run_1", 12), result("run_2", 30)])).not.toHaveBeenCalled();
  });

  it.each([
    { name: "a run is still loading", results: [result("run_1", 12), result("run_2", undefined)] },
    { name: "the data is another page's placeholder", results: [result("run_1", 12, true)] },
  ])("waits while $name", ({ results }) => {
    expect(renderOnPage(2, results)).not.toHaveBeenCalled();
  });

  it("leaves a page that is in range", () => {
    expect(renderOnPage(1, [result("run_1", 12)])).not.toHaveBeenCalled();
  });
});

const groupResult = (taskId: string, total: number): MappedPageResult => ({
  data: { task_instances: [], total_entries: total },
  isPlaceholderData: false,
  page: 2,
  pageKey: "maintain",
  runId: "run_1",
  taskId,
});

describe("useClampMappedPages for a mapped task group", () => {
  it("clamps the group's page by the most map indexes any of its tasks has", () => {
    const setMappedPage = vi.fn();

    vi.mocked(useGroups).mockReturnValue({
      mappedPages: { maintain: 2 },
      mappedTaskIds: ["maintain.optimize", "maintain.expire"],
      openGroupIds: ["maintain"],
      setMappedPage,
      toggleGroupId: vi.fn(),
    } as unknown as ReturnType<typeof useGroups>);
    renderHook(() =>
      useClampMappedPages([groupResult("maintain.optimize", 12), groupResult("maintain.expire", 5)]),
    );

    expect(setMappedPage).toHaveBeenCalledWith("maintain", 1);
    expect(setMappedPage).not.toHaveBeenCalledWith("maintain.optimize", expect.anything());
  });
});
