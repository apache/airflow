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
import { act, render, screen, waitFor } from "@testing-library/react";
import { createMemoryRouter, RouterProvider } from "react-router-dom";
import { expect, it, vi } from "vitest";

import { SearchParamsKeys } from "src/constants/searchParams";
import { GroupsContext } from "src/context/groups";
import { BaseWrapper } from "src/utils/Wrapper";

import { GraphTaskFilters } from "./GraphTaskFilters";

it("clears its filters when the Dag's operators change, but cancels no click if it has none", async () => {
  const router = createMemoryRouter(
    [
      { element: <GraphTaskFilters />, path: "/" },
      { element: <div>next page</div>, loader: () => null, path: "/next" },
    ],
    { initialEntries: [`/?${SearchParamsKeys.GRAPH_OPERATOR}=BashOperator`] },
  );
  const withOperators = (allOperators: Array<string>) => (
    <BaseWrapper>
      <GroupsContext.Provider
        value={{
          allGroupIds: [],
          allOperators,
          mappedPages: {},
          mappedTaskIds: [],
          openGroupIds: [],
          setAllGroupIds: vi.fn(),
          setMappedPage: vi.fn(),
          setOpenGroupIds: vi.fn(),
          toggleGroupId: vi.fn(),
        }}
      >
        <RouterProvider router={router} />
      </GroupsContext.Provider>
    </BaseWrapper>
  );
  const { rerender } = render(withOperators(["BashOperator"]));

  rerender(withOperators(["PythonOperator"]));
  await waitFor(() => expect(router.state.location.search).toBe(""));

  act(() => void router.navigate("/next"));
  rerender(withOperators(["BashOperator"]));
  expect(await screen.findByText("next page")).toBeInTheDocument();
});
