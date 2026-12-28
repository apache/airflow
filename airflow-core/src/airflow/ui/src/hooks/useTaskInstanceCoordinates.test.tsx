import type { PropsWithChildren } from "react";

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
import { renderHook } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { describe, expect, it } from "vitest";

import { getRegionOptions, useTaskInstanceCoordinates } from "./useTaskInstanceCoordinates";

describe("getRegionOptions", () => {
  it("omits query for a task outside a loop", () => {
    expect(getRegionOptions({})).toStrictEqual({});
  });

  it("preserves the first iteration of a loop", () => {
    expect(getRegionOptions({ regionId: "r", regionIndex: 0 })).toStrictEqual({
      query: { region_id: "r", region_index: 0 },
    });
  });
});

const renderAt = (url: string) =>
  renderHook(useTaskInstanceCoordinates, {
    wrapper: ({ children }: PropsWithChildren) => (
      <MemoryRouter initialEntries={[url]}>
        <Routes>
          <Route element={children} path="/tasks/:taskId" />
          <Route element={children} path="/tasks/:taskId/mapped/:mapIndex" />
        </Routes>
      </MemoryRouter>
    ),
  }).result.current;

describe("useTaskInstanceCoordinates", () => {
  it("reads the region coordinate from the url", () => {
    expect(renderAt("/tasks/load?region_id=r&region_index=2")).toEqual({ regionId: "r", regionIndex: 2 });
  });

  it("keeps it on a map index, which repeats in each iteration of a loop", () => {
    expect(renderAt("/tasks/load/mapped/4?region_id=r&region_index=4")).toEqual({
      regionId: "r",
      regionIndex: 4,
    });
  });
});
