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
import { http, HttpResponse } from "msw";
import { beforeAll, describe, expect, it } from "vitest";

import { assetWithDependencies } from "src/mocks/handlers/assets";
import { server } from "src/mocks/server";
import { AppWrapper } from "src/utils/AppWrapper";
import { preloadAppRoutes } from "src/utils/preloadAppRoutes";

beforeAll(() => preloadAppRoutes(["/assets/1"]));

const assetWithWatcherStatus = (status: string) => ({
  ...assetWithDependencies,
  watchers: assetWithDependencies.watchers.map((watcher) => ({ ...watcher, status })),
});

describe("Asset page refresh", () => {
  it.each([
    { expectedRefreshes: 1, status: "pending" },
    { expectedRefreshes: 0, status: "running" },
  ])(
    "refreshes the asset while a watcher is $status: $expectedRefreshes time(s) in 4 seconds",
    async ({ expectedRefreshes, status }) => {
      let requests = 0;

      server.use(
        http.get("/api/v2/assets/:assetId", () => {
          requests += 1;

          return HttpResponse.json(assetWithWatcherStatus(status));
        }),
      );

      render(<AppWrapper initialEntries={["/assets/1"]} />);

      // The first render loads the lazy page modules; under a full parallel run that takes over a second.
      await screen.findByRole("button", { name: "1 watcher" }, { timeout: 5000 });
      // Other parts of the page ask for the asset too when they first render.
      const loadRequests = requests;

      // The mocked auto_refresh_interval is 3 seconds.
      await new Promise((resolve) => {
        setTimeout(resolve, 4000);
      });

      expect(requests - loadRequests).toBe(expectedRefreshes);
    },
    10_000,
  );
});
