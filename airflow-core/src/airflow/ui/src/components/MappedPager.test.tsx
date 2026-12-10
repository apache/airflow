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
import { fireEvent, render, screen } from "@testing-library/react";
import "@testing-library/jest-dom/vitest";
import { describe, expect, it, vi } from "vitest";

import { Wrapper } from "src/utils/Wrapper";

import { MappedPager } from "./MappedPager";

describe("MappedPager", () => {
  it("shows the position as pages and steps between them", () => {
    const onPageChange = vi.fn();

    render(<MappedPager onPageChange={onPageChange} page={1} pageCount={5} />, { wrapper: Wrapper });

    expect(screen.getByText("2/5")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: /nextPage/u }));
    expect(onPageChange).toHaveBeenLastCalledWith(2);
    fireEvent.click(screen.getByRole("button", { name: /previousPage/u }));
    expect(onPageChange).toHaveBeenLastCalledWith(0);
  });

  it.each([
    { label: /previousPage/u, page: 0 },
    { label: /nextPage/u, page: 2 },
  ])("disables $label at the end of the pages", ({ label, page }) => {
    render(<MappedPager onPageChange={vi.fn()} page={page} pageCount={3} />, { wrapper: Wrapper });

    expect(screen.getByRole("button", { name: label })).toBeDisabled();
  });

  it.each([0, 1])("is hidden with %s page(s)", (pageCount) => {
    const { container } = render(<MappedPager onPageChange={vi.fn()} page={0} pageCount={pageCount} />, {
      wrapper: Wrapper,
    });

    expect(container).toBeEmptyDOMElement();
  });

  it("takes a text color for filled backgrounds, arrows included", () => {
    render(<MappedPager color="#111111" onPageChange={vi.fn()} page={0} pageCount={3} />, {
      wrapper: Wrapper,
    });

    expect(screen.getByText("1/3")).toHaveStyle({ color: "#111111" });
    expect(screen.getByRole("button", { name: /nextPage/u })).toHaveStyle({ color: "#111111" });
  });

  it("does not pass clicks on to the row or node it sits in", () => {
    const onRowClick = vi.fn();

    render(
      // eslint-disable-next-line jsx-a11y/click-events-have-key-events, jsx-a11y/no-static-element-interactions
      <div onClick={onRowClick}>
        <MappedPager onPageChange={vi.fn()} page={0} pageCount={3} />
      </div>,
      { wrapper: Wrapper },
    );
    fireEvent.click(screen.getByRole("button", { name: /nextPage/u }));

    expect(onRowClick).not.toHaveBeenCalled();
  });
});
