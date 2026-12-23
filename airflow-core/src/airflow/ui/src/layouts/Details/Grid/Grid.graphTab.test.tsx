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
import { fireEvent, render, screen } from "@testing-library/react";
import { BrowserRouter, Route, Routes } from "react-router-dom";
import { afterEach, describe, expect, it } from "vitest";

import type {
  GridRunsResponse,
  LightGridTaskInstanceSummary,
  TaskInstanceResponse,
} from "openapi/requests/types.gen";

import { GroupsProvider } from "src/context/groups";
import { TimezoneProvider } from "src/context/timezone";
import { useNavigation } from "src/hooks/navigation";
import { BaseWrapper } from "src/utils/Wrapper";

import { GridButton } from "./GridButton";
import { GridTI } from "./GridTI";
import { MappedGridTI } from "./MappedGridTI";
import { TaskNames } from "./TaskNames";
import type { GridTask } from "./utils";

const runs = [{ run_id: "run_2" }, { run_id: "run_1" }] as Array<GridRunsResponse>;
const tasks: Array<GridTask> = [
  { depth: 0, id: "extract", is_mapped: false, label: "extract" },
  { depth: 0, id: "transform", is_mapped: false, isGroup: true, label: "transform" },
  { depth: 0, id: "load[4]", is_mapped: false, label: "[4]", mapIndex: 4, mapParent: "load" },
];

// Everything in the Grid that builds its own link; the other cells go through buildTaskInstanceUrl.
const GridLinks = () => {
  useNavigation({ runs, tasks });

  return (
    <GroupsProvider dagId="dag">
      <GridButton
        dagId="dag"
        runAfter="2026-04-21T00:00:00+00:00"
        runId="run_2"
        searchParams=""
        state="success"
      />
      <GridTI
        dagId="dag"
        instance={{ dag_version_number: null, task_id: "removed" } as LightGridTaskInstanceSummary}
        label="removed"
        runId="run_2"
        taskId="removed"
      />
      <MappedGridTI
        dagId="dag"
        instance={{ map_index: 4 } as TaskInstanceResponse}
        mapIndex={4}
        rowId="load[4]"
        runId="run_2"
        taskId="load"
      />
      <TaskNames nodes={tasks} />
    </GroupsProvider>
  );
};

const renderAt = (path: string) => {
  globalThis.history.replaceState({}, "", path);
  render(
    <BaseWrapper>
      <TimezoneProvider>
        <BrowserRouter>
          <Routes>
            <Route element={<GridLinks />} path="/dags/:dagId/runs/:runId/*" />
            <Route element={<GridLinks />} path="/dags/:dagId/tasks/:taskId/*" />
          </Routes>
        </BrowserRouter>
      </TimezoneProvider>
    </BaseWrapper>,
  );
};

describe("the Graph tab, from the Grid", () => {
  afterEach(() => globalThis.history.replaceState({}, "", "/"));

  it.each([
    { tab: "graph", tabPath: "/graph" },
    { tab: "details", tabPath: "" },
  ])("is kept open by every link, unlike the other tabs: $tab", ({ tab, tabPath }) => {
    renderAt(`/dags/dag/runs/run_1/${tab}`);

    expect(screen.getAllByRole("link").map((link) => link.getAttribute("href"))).toEqual([
      `/dags/dag/runs/run_2${tabPath}`,
      `/dags/dag/tasks/removed${tabPath}`,
      `/dags/dag/runs/run_2/tasks/load/mapped/4${tabPath}`,
      `/dags/dag/tasks/extract${tabPath}`,
      `/dags/dag/tasks/group/transform${tabPath}`,
      `/dags/dag/runs/run_1/tasks/load/mapped/4${tabPath}`,
    ]);
  });

  it.each([
    { from: "/dags/dag/runs/run_1", key: "ArrowRight", to: "/dags/dag/runs/run_2" },
    { from: "/dags/dag/tasks/extract", key: "ArrowDown", to: "/dags/dag/tasks/group/transform" },
  ])("is kept open by $key", ({ from, key, to }) => {
    renderAt(`${from}/graph`);
    fireEvent.keyDown(document.body, { code: key, key, shiftKey: true });

    expect(globalThis.location.pathname).toBe(`${to}/graph`);
  });
});
