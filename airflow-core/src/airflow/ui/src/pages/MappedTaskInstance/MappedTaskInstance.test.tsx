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
import { expect, it, vi } from "vitest";

import { useGridTiSummariesStream } from "src/queries/useGridTISummaries.ts";
import { Wrapper } from "src/utils/Wrapper";

import { MappedTaskInstance } from "./MappedTaskInstance";

vi.mock("react-router-dom", async (importOriginal) => ({
  ...(await importOriginal()),
  useParams: () => ({ dagId: "dag", runId: "run", taskId: "load" }),
}));
vi.mock("openapi/queries", async (importOriginal) => ({
  ...(await importOriginal()),
  useDagRunServiceGetDagRun: () => ({ data: undefined }),
}));
vi.mock("src/queries/useGridTISummaries.ts", () => ({ useGridTiSummariesStream: vi.fn() }));
vi.mock("./Header", () => ({ Header: () => <div>header</div> }));

it("holds the header's place until the run's task instances arrive", () => {
  const stream = vi.mocked(useGridTiSummariesStream);

  stream.mockReturnValue({ summariesByRunId: new Map() });
  const { rerender } = render(<MappedTaskInstance />, { wrapper: Wrapper });

  expect(screen.getByTestId("header-card-skeleton")).toBeInTheDocument();

  const summaries = { dag_id: "dag", run_id: "run", task_instances: [{ task_id: "load" }] };

  stream.mockReturnValue({ summariesByRunId: new Map([["run", summaries]]) } as unknown as ReturnType<
    typeof useGridTiSummariesStream
  >);
  rerender(<MappedTaskInstance />);

  expect(screen.getByText("header")).toBeInTheDocument();
  expect(screen.queryByTestId("header-card-skeleton")).not.toBeInTheDocument();
});
