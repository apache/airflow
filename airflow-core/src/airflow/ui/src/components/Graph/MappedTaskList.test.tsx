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
import { render, screen } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import "@testing-library/jest-dom/vitest";
import { describe, expect, it, vi } from "vitest";

import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { BaseWrapper } from "src/utils/Wrapper";

import { MappedTaskList } from "./MappedTaskList";

const instances = [
  { map_index: 3, rendered_map_index: null, state: "success" },
  { map_index: 4, region_id: "pass", region_index: 4, rendered_map_index: "us-east", state: "failed" },
  { map_index: 5, rendered_map_index: "5", state: "skipped" },
  { map_index: 6, rendered_map_index: "s3://lake/raw/2026/12/08/file_0042.parquet", state: "success" },
] as unknown as Array<TaskInstanceResponse>;

const renderAt = (url: string, pageCount = 1) => {
  const list = (
    <MappedTaskList
      dagId="dag"
      instances={instances}
      onPageChange={vi.fn()}
      page={0}
      pageCount={pageCount}
      runId="run"
      taskId="load"
    />
  );

  return render(
    <BaseWrapper>
      <MemoryRouter initialEntries={[url]}>
        <Routes>
          <Route element={list} path="/dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex" />
          <Route element={list} path="*" />
        </Routes>
      </MemoryRouter>
    </BaseWrapper>,
  );
};

describe("MappedTaskList", () => {
  it("links each map index to its instance, in its loop iteration, and drops the pinned try", () => {
    renderAt("/dags/dag/runs/run?try_number=2&region_index=1&view=graph");

    const links = screen.getAllByRole("link");

    expect(links.map((link) => link.getAttribute("href"))).toEqual([
      "/dags/dag/runs/run/tasks/load/mapped/3?view=graph",
      "/dags/dag/runs/run/tasks/load/mapped/4?view=graph&region_id=pass&region_index=4",
      "/dags/dag/runs/run/tasks/load/mapped/5?view=graph",
      "/dags/dag/runs/run/tasks/load/mapped/6?view=graph",
    ]);
    expect(screen.getByText("[3]")).toBeInTheDocument();
    // The index leads a rendered label so truncated labels stay apart.
    expect(screen.getByText("[4]")).toBeInTheDocument();
    expect(screen.getByText("us-east")).toBeInTheDocument();
    // Without a map_index_template the API renders the bare index, which is not repeated.
    expect(screen.getByText("[5]")).toBeInTheDocument();
    expect(screen.queryByText("5")).not.toBeInTheDocument();
    // Long labels truncate in the middle so the distinguishing tail stays visible.
    expect(screen.getByText("0042.parquet")).toBeInTheDocument();
  });

  it("keeps the Graph tab open on each map index", () => {
    renderAt("/dags/dag/runs/run/tasks/load/mapped/3/graph?root=load");

    expect(screen.getAllByRole("link").map((link) => link.getAttribute("href"))).toEqual([
      "/dags/dag/runs/run/tasks/load/mapped/3/graph?root=load",
      "/dags/dag/runs/run/tasks/load/mapped/4/graph?root=load&region_id=pass&region_index=4",
      "/dags/dag/runs/run/tasks/load/mapped/5/graph?root=load",
      "/dags/dag/runs/run/tasks/load/mapped/6/graph?root=load",
    ]);
  });

  it("ends with the pager when the map indexes span more than one page", () => {
    renderAt("/dags/dag/runs/run", 3);

    expect(screen.getByText("1/3")).toBeInTheDocument();
  });

  it("has no pager for a single page", () => {
    renderAt("/dags/dag/runs/run");

    expect(screen.queryByText("1/1")).not.toBeInTheDocument();
  });
});
