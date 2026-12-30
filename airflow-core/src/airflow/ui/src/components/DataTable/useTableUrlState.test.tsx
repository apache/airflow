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
import type { ReactNode } from "react";

import { renderHook, waitFor } from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";

import { tableSortKey } from "src/constants/localStorage";

import { useTableURLState } from "./useTableUrlState";

vi.mock("src/queries/useConfig", () => ({ useConfig: () => 50 }));

const createWrapper = (initialEntries: Array<string>) => {
  const Wrapper = ({ children }: { readonly children: ReactNode }) => (
    <MemoryRouter initialEntries={initialEntries}>{children}</MemoryRouter>
  );

  return Wrapper;
};

describe("useTableURLState disallowedSortIds", () => {
  afterEach(() => {
    globalThis.localStorage.clear();
  });

  it("drops and prunes disallowed sorts saved in localStorage on initial render", async () => {
    const storageKey = tableSortKey("/dag_runs");

    globalThis.localStorage.setItem(storageKey, JSON.stringify([{ desc: true, id: "conf" }]));

    const { result } = renderHook(() => useTableURLState(undefined, { disallowedSortIds: ["conf"] }), {
      wrapper: createWrapper(["/dag_runs"]),
    });

    // Stripped synchronously before the first data query runs.
    expect(result.current.tableURLState.sorting).toEqual([]);

    await waitFor(() => expect(globalThis.localStorage.getItem(storageKey)).toEqual("[]"));
  });

  it("drops disallowed sorts from URL search params while preserving valid sorts and filters", async () => {
    const { result } = renderHook(
      () => {
        const location = useLocation();
        const state = useTableURLState(undefined, { disallowedSortIds: ["conf"] });

        return { location, state };
      },
      { wrapper: createWrapper(["/dag_runs?sort=-conf&sort=start_date&state=failed"]) },
    );

    expect(result.current.state.tableURLState.sorting).toEqual([{ desc: false, id: "start_date" }]);

    await waitFor(() => {
      const params = new URLSearchParams(result.current.location.search);

      expect(params.getAll("sort")).toEqual(["start_date"]);
      expect(params.get("state")).toEqual("failed");
    });
  });

  it("keeps valid stored sorts untouched", () => {
    const storageKey = tableSortKey("/dag_runs");
    const saved = [{ desc: false, id: "run_after" }];

    globalThis.localStorage.setItem(storageKey, JSON.stringify(saved));

    const { result } = renderHook(() => useTableURLState(undefined, { disallowedSortIds: ["conf"] }), {
      wrapper: createWrapper(["/dag_runs"]),
    });

    expect(result.current.tableURLState.sorting).toEqual(saved);
    expect(globalThis.localStorage.getItem(storageKey)).toEqual(JSON.stringify(saved));
  });
});
