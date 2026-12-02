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
import { describe, expect, it, vi } from "vitest";

import { Wrapper } from "src/utils/Wrapper";

import { MatchAnywhereHint } from "./MatchAnywhereHint";

describe("MatchAnywhereHint", () => {
  it("suggests matching anywhere when a prefix search finds nothing", () => {
    const onToggle = vi.fn();

    render(
      <MatchAnywhereHint advancedSearch={{ enabled: false, onToggle }} search="bank">
        No Dags found
      </MatchAnywhereHint>,
      { wrapper: Wrapper },
    );

    expect(screen.getByText("No Dags found")).toBeDefined();
    expect(screen.getByTestId("match-anywhere-hint")).toBeDefined();

    fireEvent.click(screen.getByTestId("match-anywhere-enable"));

    expect(onToggle).toHaveBeenCalledWith(true);
  });

  it.each([
    { enabled: false, search: "" },
    { enabled: true, search: "bank" },
  ])("shows only the message when search=$search and enabled=$enabled", ({ enabled, search }) => {
    render(
      <MatchAnywhereHint advancedSearch={{ enabled, onToggle: vi.fn() }} search={search}>
        No Dags found
      </MatchAnywhereHint>,
      { wrapper: Wrapper },
    );

    expect(screen.getByText("No Dags found")).toBeDefined();
    expect(screen.queryByTestId("match-anywhere-hint")).toBeNull();
  });
});
