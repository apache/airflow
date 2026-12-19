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
import { render, waitFor } from "@testing-library/react";
import { ReactFlowProvider } from "@xyflow/react";
import { http, HttpResponse } from "msw";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { describe, expect, it, vi } from "vitest";

import { GroupsProvider } from "src/context/groups";
import { server } from "src/mocks/server";
import { BaseWrapper } from "src/utils/Wrapper";

import { AssetGraph } from "./AssetGraph";

// testsSetup.ts renders nothing for the asset graph in every other test.
vi.unmock("src/pages/Asset/AssetGraph");
// The layout runs ELK in a Worker, which the test environment lacks; the requests are what is tested.
vi.mock("src/components/Graph/useGraphLayout", () => ({
  useGraphLayout: () => ({ data: undefined, isPending: false }),
}));

const buildGraph = (triggerStatus: string) => ({
  edges: [{ source_id: "asset-watcher:1:5", target_id: "asset:1" }],
  nodes: [
    { id: "asset:1", label: "asset_with_dependencies", type: "asset" },
    {
      id: "asset-watcher:1:5",
      label: "my_watcher",
      trigger_id: 5,
      trigger_status: triggerStatus,
      type: "asset-watcher",
    },
  ],
});

describe("Asset graph refresh", () => {
  it.each([
    { expectedRequests: 2, status: "pending" },
    { expectedRequests: 1, status: "running" },
  ])(
    "polls the graph while a watcher is $status: $expectedRequests request(s) in 4 seconds",
    async ({ expectedRequests, status }) => {
      let requests = 0;

      server.use(
        http.get("/ui/dependencies", ({ request }) => {
          if (new URL(request.url).searchParams.get("node_id") === "asset:1") {
            requests += 1;
          }

          return HttpResponse.json(buildGraph(status));
        }),
      );

      render(
        <BaseWrapper>
          <MemoryRouter initialEntries={["/assets/1"]}>
            <Routes>
              <Route
                element={
                  <ReactFlowProvider>
                    <GroupsProvider dagId="~">
                      <AssetGraph />
                    </GroupsProvider>
                  </ReactFlowProvider>
                }
                path="/assets/:assetId"
              />
            </Routes>
          </MemoryRouter>
        </BaseWrapper>,
      );

      await waitFor(() => expect(requests).toBe(1));
      // The mocked auto_refresh_interval is 3 seconds.
      await new Promise((resolve) => {
        setTimeout(resolve, 4000);
      });

      expect(requests).toBe(expectedRequests);
    },
    10_000,
  );
});
