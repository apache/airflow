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
import { render, screen } from "@testing-library/react";
import { MemoryRouter, Route, Routes, useLocation, useNavigationType } from "react-router-dom";
import { afterEach, describe, expect, it } from "vitest";

import { GRAPH_AS_TAB_KEY } from "src/constants/localStorage";
import { BaseWrapper } from "src/utils/Wrapper";

import { DetailsPanel } from "./DetailsPanel";

const Location = () => {
  const { pathname, search } = useLocation();

  return <output>{`${useNavigationType()} ${pathname}${search}`}</output>;
};

const renderGraphTab = () =>
  render(
    <BaseWrapper>
      <MemoryRouter initialEntries={["/dags/my_dag/graph?limit=5"]}>
        <Location />
        <Routes>
          <Route
            element={
              <DetailsPanel
                tabs={[
                  { label: "overview", search: "try_number=2", value: "" },
                  { label: "runs", value: "runs" },
                ]}
              />
            }
            path="/dags/:dagId"
          >
            <Route element="tab content" index />
            <Route element="unused" path="graph" />
          </Route>
        </Routes>
      </MemoryRouter>
    </BaseWrapper>,
  );

const getTabPaths = () => screen.getAllByRole("link").map((link) => link.getAttribute("href"));

describe("DetailsPanel", () => {
  afterEach(() => localStorage.clear());

  it("lists the Graph tab second, and leaves its content to DetailsLayout", () => {
    localStorage.setItem(GRAPH_AS_TAB_KEY, "true");
    renderGraphTab();

    expect(screen.getByRole("status")).toHaveTextContent("POP /dags/my_dag/graph?limit=5");
    expect(getTabPaths()).toEqual([
      "/dags/my_dag?try_number=2",
      "/dags/my_dag/graph?try_number=2",
      "/dags/my_dag/runs",
    ]);
    expect(screen.queryByText("unused")).not.toBeInTheDocument();
  });

  it("opens the first tab for a Graph link when the Graph is not shown as a tab", () => {
    renderGraphTab();

    expect(screen.getByRole("status")).toHaveTextContent("REPLACE /dags/my_dag?limit=5");
    expect(screen.getByText("tab content")).toBeInTheDocument();
    expect(getTabPaths()).toEqual(["/dags/my_dag?try_number=2", "/dags/my_dag/runs"]);
  });

  // NavTabs only carries the filters it is handed, and leaving them out still type-checks, so this
  // is what catches the panel dropping them: switching tabs would then clear the Grid's filters.
  it("carries the Grid's filters onto its tabs", () => {
    render(
      <BaseWrapper>
        <MemoryRouter initialEntries={["/dags/my_dag/runs/my_run?state=failed&run_type=manual"]}>
          <DetailsPanel tabs={[{ label: "Details", value: "details" }]} />
        </MemoryRouter>
      </BaseWrapper>,
    );

    const href = screen.getByRole("link", { name: "Details" }).getAttribute("href") ?? "";

    expect(Object.fromEntries(new URL(href, "http://localhost").searchParams)).toStrictEqual({
      run_type: "manual",
      state: "failed",
    });
  });
});
