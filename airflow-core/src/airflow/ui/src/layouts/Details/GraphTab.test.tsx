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
import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { Link, MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { showAllDependenciesKey } from "src/constants/localStorage";
import { GroupsContext, type GroupsContextType, useGroups } from "src/context/groups";
import { BaseWrapper } from "src/utils/Wrapper";

import { GraphTab } from "./GraphTab";

vi.mock("src/components/DagVersionSelect", () => ({ DagVersionSelect: () => <div>version select</div> }));
vi.mock("src/components/Graph/DirectionDropdown", () => ({ DirectionDropdown: () => <div>direction</div> }));
vi.mock("src/components/GraphTaskFilters", () => ({ GraphTaskFilters: () => <div>task filters</div> }));

// Stands in for the Graph with what it does to the state it shares with the Grid.
vi.mock("./Graph", () => ({
  Graph: () => {
    const { mappedPages, setAllGroupIds, setMappedPage } = useGroups();

    return (
      <>
        <output>{mappedPages.load}</output>
        <button onClick={() => setMappedPage("load", 1)} type="button">
          page the graph
        </button>
        <button onClick={() => setAllGroupIds([])} type="button">
          report filtered groups
        </button>
      </>
    );
  },
}));

const shared: GroupsContextType = {
  allGroupIds: ["transform"],
  allOperators: [],
  mappedPages: { load: 5 },
  mappedTaskIds: ["load"],
  openGroupIds: ["load"],
  setAllGroupIds: vi.fn(),
  setMappedPage: vi.fn(),
  setOpenGroupIds: vi.fn(),
  toggleGroupId: vi.fn(),
};

describe("GraphTab", () => {
  afterEach(() => {
    localStorage.clear();
  });

  beforeEach(() => {
    render(
      <BaseWrapper>
        <MemoryRouter initialEntries={["/dags/dag/runs/run/graph"]}>
          <Link to="/dags/dag/runs/other_run/graph">other run</Link>
          <GroupsContext.Provider value={shared}>
            <Routes>
              <Route element={<GraphTab />} path="/dags/:dagId/runs/:runId/graph" />
            </Routes>
          </GroupsContext.Provider>
        </MemoryRouter>
      </BaseWrapper>,
    );
  });

  it("holds the Graph's filters and options", async () => {
    expect(screen.getByText("task filters")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: /options/iu }));
    expect(screen.getByText("version select")).toBeInTheDocument();
    expect(screen.getByText("direction")).toBeInTheDocument();

    fireEvent.click(screen.getByText("panel.dependencies.allDagDependencies"));
    await waitFor(() => expect(localStorage.getItem(showAllDependenciesKey("dag"))).toBe("true"));
  });

  it("does not narrow the groups the Grid can expand", () => {
    fireEvent.click(screen.getByText("report filtered groups"));

    expect(shared.setAllGroupIds).not.toHaveBeenCalled();
  });

  it("pages map indexes on its own, from the Grid's page and until the selection changes", () => {
    expect(screen.getByRole("status")).toHaveTextContent("5");

    fireEvent.click(screen.getByText("page the graph"));
    expect(screen.getByRole("status")).toHaveTextContent("1");
    expect(shared.setMappedPage).not.toHaveBeenCalled();

    fireEvent.click(screen.getByText("other run"));
    expect(screen.getByRole("status")).toHaveTextContent("5");
  });
});
