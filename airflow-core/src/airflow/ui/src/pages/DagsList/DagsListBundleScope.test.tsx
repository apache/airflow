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
import { http, HttpResponse } from "msw";
import { afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";

import { server } from "src/mocks/server";
import { AppWrapper } from "src/utils/AppWrapper";
import { preloadAppRoutes } from "src/utils/preloadAppRoutes";

beforeAll(() => preloadAppRoutes(["/dags"]));

afterEach(() => {
  localStorage.clear();
});

const treeValues = () => screen.getAllByRole("treeitem", { hidden: true }).map((item) => item.dataset.value);

const scopeSelect = () => screen.getByRole("combobox", { name: /folders\.bundle|bundle/iu });

// Both bundles keep their own folder, so carrying one bundle's path into the other finds nothing.
const trackDagRequests = () => {
  const requests: Array<URLSearchParams> = [];

  server.use(
    http.get("/ui/dags", ({ request }) => {
      requests.push(new URL(request.url).searchParams);

      return HttpResponse.json({ dags: [], total_entries: 0 });
    }),
  );

  return requests;
};

describe("Bundle scope in the folder panel", () => {
  beforeEach(() => {
    server.use(
      http.get("/ui/dags/folders", () =>
        HttpResponse.json({
          folders: [
            { bundle_name: "analytics", folder: "team_a" },
            { bundle_name: "reporting", folder: "team_b" },
          ],
          total_entries: 2,
        }),
      ),
      http.get("/api/v2/dagBundles", () =>
        HttpResponse.json({
          dag_bundles: [
            { active: true, name: "analytics" },
            { active: true, name: "reporting" },
          ],
          total_entries: 2,
        }),
      ),
    );
  });

  it("lists only the folders of the bundle picked in the switcher", async () => {
    const requests = trackDagRequests();

    render(<AppWrapper initialEntries={["/dags"]} />);

    await screen.findByRole("tree");
    await waitFor(() => expect(requests.at(-1)?.get("bundle_name")).toBeNull());
    expect(treeValues()).toContain("folder:analytics:team_a");
    expect(treeValues()).toContain("folder:reporting:team_b");

    fireEvent.change(scopeSelect(), { target: { value: "analytics" } });

    await waitFor(() => expect(requests.at(-1)?.get("bundle_name")).toBe("analytics"));
    await waitFor(() => expect(treeValues().length).toBeGreaterThan(0));
    expect(treeValues().every((value) => value?.startsWith("folder:analytics:"))).toBe(true);
    expect(treeValues().some((value) => value?.startsWith("bundle:"))).toBe(false);
  });

  it("drops the folder selection when the scope changes", async () => {
    const requests = trackDagRequests();

    render(<AppWrapper initialEntries={["/dags?bundle_name=analytics&dag_folder=team_a"]} />);

    await screen.findByRole("tree");
    await waitFor(() => {
      expect(requests.at(-1)?.get("bundle_name")).toBe("analytics");
      expect(requests.at(-1)?.get("relative_fileloc_prefix")).toBe("team_a");
    });

    fireEvent.change(scopeSelect(), { target: { value: "reporting" } });

    await waitFor(() => expect(requests.at(-1)?.get("bundle_name")).toBe("reporting"));
    expect(requests.at(-1)?.get("relative_fileloc_prefix")).toBeNull();
  });

  it("keeps the bundle level when only one bundle holds folders", async () => {
    const requests = trackDagRequests();

    server.use(
      http.get("/ui/dags/folders", () =>
        HttpResponse.json({ folders: [{ bundle_name: "analytics", folder: "team_a" }], total_entries: 1 }),
      ),
    );

    render(<AppWrapper initialEntries={["/dags"]} />);

    await screen.findByRole("tree");
    await waitFor(() => expect(treeValues()).toEqual(["bundle:analytics", "folder:analytics:team_a"]));

    const bundleNode = screen
      .getAllByRole("treeitem", { hidden: true })
      .find((item) => item.dataset.value === "bundle:analytics");

    expect(bundleNode).toHaveAttribute("aria-expanded", "true");
    expect(requests.at(-1)?.get("bundle_name")).toBeNull();
  });
});
