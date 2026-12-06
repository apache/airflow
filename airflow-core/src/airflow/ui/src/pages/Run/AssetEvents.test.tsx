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
import { render, waitFor } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, expect, it, vi } from "vitest";

import { AssetService, DagRunService } from "openapi/requests";

import { BaseWrapper } from "src/utils/Wrapper";

import { AssetEvents } from "./AssetEvents";

vi.mock("src/queries/useConfig", () => ({
  useConfig: (key: string) => (key === "fallback_page_limit" ? 50 : false),
}));
afterEach(() => vi.restoreAllMocks());

const renderAssetEvents = () => {
  render(
    <BaseWrapper>
      <MemoryRouter initialEntries={["/dags/my_dag/runs/run_1/asset_events"]}>
        <Routes>
          <Route element={<AssetEvents />} path="/dags/:dagId/runs/:runId/asset_events" />
        </Routes>
      </MemoryRouter>
    </BaseWrapper>,
  );
};

it("fetches events created by the run", async () => {
  const dagRun = vi.spyOn(DagRunService, "getDagRun").mockResolvedValue({
    dag_id: "my_dag",
    dag_run_id: "run_1",
    run_type: "scheduled",
    state: "success",
  } as never);
  const events = vi.spyOn(AssetService, "getAssetEvents").mockResolvedValue({
    asset_events: [],
    total_entries: 0,
  });

  renderAssetEvents();

  await waitFor(() => expect(events).toHaveBeenCalled());
  expect(dagRun).toHaveBeenCalled();
  expect(events).toHaveBeenCalledWith(
    expect.objectContaining({
      limit: 50,
      offset: 0,
      orderBy: ["-timestamp"],
      sourceDagId: "my_dag",
      sourceRunId: "run_1",
    }),
  );
});

it("fetches upstream and created events for an asset-triggered run", async () => {
  const dagRun = vi.spyOn(DagRunService, "getDagRun").mockResolvedValue({
    dag_id: "my_dag",
    dag_run_id: "run_1",
    run_type: "asset_triggered",
    state: "success",
  } as never);
  const events = vi.spyOn(AssetService, "getAssetEvents").mockResolvedValue({
    asset_events: [],
    total_entries: 0,
  });
  const upstreamEvents = vi.spyOn(DagRunService, "getUpstreamAssetEvents").mockResolvedValue({
    asset_events: [],
    total_entries: 0,
  });

  renderAssetEvents();

  await waitFor(() => expect(events).toHaveBeenCalled());
  await waitFor(() => expect(upstreamEvents).toHaveBeenCalled());
  expect(dagRun).toHaveBeenCalled();
  expect(events).toHaveBeenCalledWith(
    expect.objectContaining({
      limit: 50,
      offset: 0,
      orderBy: ["-timestamp"],
      sourceDagId: "my_dag",
      sourceRunId: "run_1",
    }),
  );
});
