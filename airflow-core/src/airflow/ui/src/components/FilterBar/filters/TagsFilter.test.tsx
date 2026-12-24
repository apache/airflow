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
import type { PropsWithChildren } from "react";

import "@testing-library/jest-dom";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";

import { getDagTags } from "openapi/requests/sdk.gen";

import { BaseWrapper } from "src/utils/Wrapper";

import { FilterBar } from "../FilterBar";
import type { FilterConfig } from "../types";
import { TagsFilter } from "./TagsFilter";

vi.mock("openapi/requests/sdk.gen", { spy: true });

const wrapper = ({ children }: PropsWithChildren) => (
  <BaseWrapper>
    <MemoryRouter initialEntries={["/dags"]}>{children}</MemoryRouter>
  </BaseWrapper>
);

const tagsConfig: FilterConfig = {
  EditorComponent: TagsFilter,
  key: "tags",
  label: "Tags",
  matchModeKey: "tags_match_mode",
  supportsAdvancedSearch: true,
  type: "multiselect",
};

const openTagsEditor = async () => {
  fireEvent.click(screen.getByTestId("add-filter-button"));
  fireEvent.click(await screen.findByTestId("add-filter-tags"));
};

const typeIntoSelect = (value: string) => {
  const input = document.querySelector('input[id^="react-select"]');

  expect(input).not.toBeNull();
  fireEvent.change(input as Element, { target: { value } });
};

const getDagTagsMock = vi.mocked(getDagTags);

afterEach(() => {
  localStorage.clear();
  vi.clearAllMocks();
  cleanup();
});

describe("TagsFilter advanced search", () => {
  it("searches tags by prefix by default", async () => {
    getDagTagsMock.mockResolvedValue({
      data: { tags: ["alpha"], total_entries: 1 },
    } as unknown as Awaited<ReturnType<typeof getDagTags>>);
    render(<FilterBar configs={[tagsConfig]} onFiltersChange={vi.fn()} />, { wrapper });

    await openTagsEditor();
    typeIntoSelect("alp");

    await waitFor(() =>
      expect(getDagTagsMock).toHaveBeenCalledWith(
        expect.objectContaining({
          query: expect.objectContaining({ tag_name_prefix_pattern: "alp" }) as unknown,
        }),
      ),
    );
    expect(getDagTagsMock).not.toHaveBeenCalledWith(
      expect.objectContaining({ query: expect.objectContaining({ tag_name_pattern: "alp" }) as unknown }),
    );
  });

  it("switches to substring matching when the match-anywhere toggle is enabled", async () => {
    getDagTagsMock.mockResolvedValue({
      data: { tags: ["alpha"], total_entries: 1 },
    } as unknown as Awaited<ReturnType<typeof getDagTags>>);
    render(<FilterBar configs={[tagsConfig]} onFiltersChange={vi.fn()} />, { wrapper });

    await openTagsEditor();

    const toggle = await screen.findByTestId("advanced-search-toggle");

    expect(toggle.getAttribute("aria-pressed")).toBe("false");
    fireEvent.click(toggle);

    await waitFor(() => expect(localStorage.getItem("advanced_search-tags")).toBe("true"));

    getDagTagsMock.mockClear();
    typeIntoSelect("pha");

    await waitFor(() =>
      expect(getDagTagsMock).toHaveBeenCalledWith(
        expect.objectContaining({ query: expect.objectContaining({ tag_name_pattern: "pha" }) as unknown }),
      ),
    );
    expect(getDagTagsMock).not.toHaveBeenCalledWith(
      expect.objectContaining({
        query: expect.objectContaining({ tag_name_prefix_pattern: "pha" }) as unknown,
      }),
    );
  });

  it("shows a regex indicator on the collapsed pill while substring matching is enabled", () => {
    getDagTagsMock.mockResolvedValue({
      data: { tags: ["alpha"], total_entries: 1 },
    } as unknown as Awaited<ReturnType<typeof getDagTags>>);
    localStorage.setItem("advanced_search-tags", "true");
    render(
      <FilterBar configs={[tagsConfig]} initialValues={{ tags: ["alpha"] }} onFiltersChange={vi.fn()} />,
      { wrapper },
    );

    const pill = screen.getByTestId("tags-pill");

    expect(within(pill).getByLabelText("search.advanced.title")).toBeInTheDocument();
  });

  it("does not render the toggle without supportsAdvancedSearch", async () => {
    const plainConfig: FilterConfig = {
      key: "teams",
      label: "Teams",
      options: [{ label: "alpha", value: "alpha" }],
      type: "multiselect",
    };

    render(<FilterBar configs={[plainConfig]} onFiltersChange={vi.fn()} />, { wrapper });

    fireEvent.click(screen.getByTestId("add-filter-button"));
    fireEvent.click(await screen.findByTestId("add-filter-teams"));

    expect(screen.queryByTestId("advanced-search-toggle")).not.toBeInTheDocument();
  });

  it("renders the multiselect editor with responsive width rather than a fixed pixel width", async () => {
    getDagTagsMock.mockResolvedValue({
      data: {
        tags: ["very_long_tag_name_that_exceeds_300px_and_needs_dynamic_width"],
        total_entries: 1,
      },
    } as unknown as Awaited<ReturnType<typeof getDagTagsMock>>);
    render(<FilterBar configs={[tagsConfig]} onFiltersChange={vi.fn()} />, { wrapper });

    await openTagsEditor();

    const pillEditor = await screen.findByTestId("tags-pill-editor");

    expect(pillEditor).toHaveStyle({ maxWidth: "100%", width: "fit-content" });
  });
});
