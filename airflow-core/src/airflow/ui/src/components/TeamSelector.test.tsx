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
import { fireEvent, render, renderHook, screen, waitFor } from "@testing-library/react";
import { useForm } from "react-hook-form";
import { expect, it, vi } from "vitest";

import { TeamsService } from "openapi/requests/services.gen";

import { useFilterConfigs } from "src/constants/filterConfigs";
import { SearchParamsKeys } from "src/constants/searchParams";
import { Wrapper } from "src/utils/Wrapper";

import { FilterBar, type FilterBarProps } from "./FilterBar";
import { TeamSelector } from "./TeamSelector";

vi.mock("src/queries/useConfig", () => ({
  useConfig: (key: string) => key === "multi_team",
}));

const TeamFilterBar = ({ onFiltersChange }: Pick<FilterBarProps, "onFiltersChange">) => {
  const { getFilterConfig } = useFilterConfigs();

  return <FilterBar configs={[getFilterConfig(SearchParamsKeys.TEAMS)]} onFiltersChange={onFiltersChange} />;
};

it("shows the assigned team even when the API caps the page size", async () => {
  const listTeams = vi
    .spyOn(TeamsService, "listTeams")
    .mockResolvedValueOnce({ teams: [{ name: "alpha" }, { name: "beta" }], total_entries: 3 })
    .mockResolvedValueOnce({ teams: [{ name: "gamma" }], total_entries: 3 });
  const { result } = renderHook(() => useForm({ defaultValues: { team_name: "gamma" } }));

  render(<TeamSelector control={result.current.control} />, { wrapper: Wrapper });

  expect(await screen.findByText("gamma")).toBeVisible();
  expect(listTeams).toHaveBeenCalledTimes(2);
  expect(listTeams).toHaveBeenLastCalledWith(expect.objectContaining({ offset: 2, orderBy: ["name"] }));
});

it("loads teams only when the filter is added and lets users select a team from a later page", async () => {
  const listTeams = vi
    .spyOn(TeamsService, "listTeams")
    .mockResolvedValueOnce({ teams: [{ name: "alpha" }], total_entries: 3 })
    .mockResolvedValueOnce({ teams: [{ name: "beta" }], total_entries: 3 })
    .mockResolvedValueOnce({ teams: [], total_entries: 3 });
  const onFiltersChange = vi.fn();

  render(<TeamFilterBar onFiltersChange={onFiltersChange} />, { wrapper: Wrapper });

  expect(listTeams).not.toHaveBeenCalled();
  fireEvent.click(screen.getByTestId("add-filter-button"));
  fireEvent.click(await screen.findByTestId("add-filter-teams"));
  fireEvent.click(await screen.findByText("beta"));

  expect(listTeams).toHaveBeenCalledTimes(3);
  await waitFor(() => expect(onFiltersChange).toHaveBeenCalledWith({ teams: ["beta"] }));
});
