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
import type { PropsWithChildren } from "react";

import { act, renderHook, waitFor } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type { NodeResponse } from "openapi/requests/types.gen";

import { allGroupsKey, DEFAULT_TASK_GROUPS_EXPANDED_KEY, openGroupsKey } from "src/constants/localStorage";

import { GroupsProvider } from "./GroupsProvider";
import { useGroups } from "./useGroups";

const structure = vi.hoisted(() => ({ nodes: undefined as Array<NodeResponse> | undefined }));

vi.mock("openapi/queries", () => ({
  useStructureServiceStructureData: () => ({
    data: structure.nodes === undefined ? undefined : { edges: [], nodes: structure.nodes },
  }),
}));
vi.mock("src/hooks/useSelectedVersion", () => ({ default: () => 1 }));
const nodes: Array<NodeResponse> = [
  {
    children: [{ children: [], id: "group.nested", label: "Nested", type: "task" }],
    id: "group",
    label: "Group",
    type: "task",
  },
];
const wrapper = ({ children }: PropsWithChildren) => (
  <GroupsProvider dagId="example">{children}</GroupsProvider>
);

beforeEach(() => {
  structure.nodes = nodes;
});
afterEach(() => {
  vi.restoreAllMocks();
  localStorage.clear();
});

describe("task group defaults", () => {
  it("expands nested groups when the preference is enabled", () => {
    localStorage.setItem(DEFAULT_TASK_GROUPS_EXPANDED_KEY, "true");
    const { result } = renderHook(useGroups, { wrapper });

    expect(result.current.openGroupIds).toEqual(["group", "group.nested"]);
  });
  it.each([{ saved: [] }, { saved: ["group"] }])(
    "preserves a saved selection $saved over the default",
    ({ saved }) => {
      localStorage.setItem(DEFAULT_TASK_GROUPS_EXPANDED_KEY, "true");
      const initial = renderHook(useGroups, { wrapper });

      expect(initial.result.current.openGroupIds).toEqual(["group", "group.nested"]);
      initial.unmount();
      localStorage.setItem(openGroupsKey("example"), JSON.stringify(saved));
      const { result } = renderHook(useGroups, { wrapper });

      expect(result.current.openGroupIds).toEqual(saved);
    },
  );
  it("applies the default after structure loads without saving an empty selection", () => {
    localStorage.setItem(DEFAULT_TASK_GROUPS_EXPANDED_KEY, "true");
    structure.nodes = undefined;
    const { rerender, result } = renderHook(useGroups, { wrapper });

    expect(result.current.openGroupIds).toEqual([]);
    structure.nodes = nodes;
    rerender();
    expect(result.current.openGroupIds).toEqual(["group", "group.nested"]);
    expect(localStorage.getItem(openGroupsKey("example"))).toBeNull();
  });
  it("preserves a manual collapse after remounting", async () => {
    localStorage.setItem(DEFAULT_TASK_GROUPS_EXPANDED_KEY, "true");
    const { result, unmount } = renderHook(useGroups, { wrapper });

    act(() => result.current.toggleGroupId("group"));
    await waitFor(() => expect(result.current.openGroupIds).toEqual(["group.nested"]));
    unmount();
    const next = renderHook(useGroups, { wrapper });

    expect(next.result.current.openGroupIds).toEqual(["group.nested"]);
  });
  it("keeps collapse-all saved even with the expanded default", () => {
    localStorage.setItem(DEFAULT_TASK_GROUPS_EXPANDED_KEY, "true");
    const { result, unmount } = renderHook(useGroups, { wrapper });

    expect(result.current.openGroupIds).toEqual(["group", "group.nested"]);
    act(() => result.current.setOpenGroupIds([]));
    unmount();
    const next = renderHook(useGroups, { wrapper });

    expect(next.result.current.openGroupIds).toEqual([]);
  });
  it.each([
    { expanded: "false", selection: [] },
    { expanded: "true", selection: ["group.nested", "group"] },
  ])(
    "removes the saved selection when it matches the default (expanded: $expanded)",
    ({ expanded, selection }) => {
      localStorage.setItem(DEFAULT_TASK_GROUPS_EXPANDED_KEY, expanded);
      localStorage.setItem(openGroupsKey("example"), JSON.stringify(["group.nested"]));
      const { result } = renderHook(useGroups, { wrapper });

      act(() => result.current.setOpenGroupIds(selection));
      expect(result.current.openGroupIds).toEqual(selection);
      expect(localStorage.getItem(openGroupsKey("example"))).toBeNull();
    },
  );
  it("removes the saved group list when the Dag has no groups", () => {
    localStorage.setItem(allGroupsKey("example"), JSON.stringify(["group"]));
    structure.nodes = [];
    renderHook(useGroups, { wrapper });

    expect(localStorage.getItem(allGroupsKey("example"))).toBeNull();
  });
  it("toggles a group when localStorage is full", async () => {
    vi.spyOn(localStorage, "setItem").mockImplementation(() => {
      throw new DOMException("Quota exceeded", "QuotaExceededError");
    });
    const { result } = renderHook(useGroups, { wrapper });

    act(() => result.current.toggleGroupId("group"));
    await waitFor(() => expect(result.current.openGroupIds).toEqual(["group"]));
  });
});

const routerWrapper =
  (url: string) =>
  ({ children }: PropsWithChildren) => (
    <MemoryRouter initialEntries={[url]}>
      <Routes>
        <Route
          element={<GroupsProvider dagId="example">{children}</GroupsProvider>}
          path="/tasks/:taskId/mapped/:mapIndex"
        />
        <Route element={<GroupsProvider dagId="example">{children}</GroupsProvider>} path="*" />
      </Routes>
    </MemoryRouter>
  );

describe("mapped tasks", () => {
  const mappedNodes: Array<NodeResponse> = [
    { id: "load", is_mapped: true, label: "Load", type: "task" },
    {
      children: [{ id: "group.load", is_mapped: true, label: "Load", type: "task" }],
      id: "group",
      label: "Group",
      type: "task",
    },
    { id: "plain", is_mapped: false, label: "Plain", type: "task" },
  ];

  it("lists the mapped tasks, and opens them with the groups", async () => {
    structure.nodes = mappedNodes;
    const { result } = renderHook(useGroups, { wrapper });

    expect(result.current.mappedTaskIds).toEqual(["load", "group.load"]);
    expect(result.current.allGroupIds).toEqual(["group"]);
    act(() => result.current.toggleGroupId("load"));
    await waitFor(() => expect(result.current.openGroupIds).toEqual(["load"]));
  });

  it("keeps a page per mapped task", () => {
    structure.nodes = mappedNodes;
    const { result } = renderHook(useGroups, { wrapper });

    act(() => result.current.setMappedPage("load", 3));
    expect(result.current.mappedPages).toEqual({ load: 3 });
  });

  it("expands the selected mapped instance's task and pages to it", async () => {
    structure.nodes = mappedNodes;
    const { result } = renderHook(useGroups, { wrapper: routerWrapper("/tasks/load/mapped/14") });

    await waitFor(() => expect(result.current.openGroupIds).toEqual(["load"]));
    expect(result.current.mappedPages).toEqual({ load: 1 });
  });
});
