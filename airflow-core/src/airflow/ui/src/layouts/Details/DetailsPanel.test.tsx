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
import { MemoryRouter } from "react-router-dom";
import { describe, expect, it } from "vitest";

import { BaseWrapper } from "src/utils/Wrapper";

import { DetailsPanel } from "./DetailsPanel";

describe("DetailsPanel", () => {
  // NavTabs only carries the filters it is handed, and leaving them out still type-checks, so this
  // is what catches the panel dropping them: switching tabs would then clear the Grid's filters.
  it("carries the Grid's filters onto its tabs", () => {
    render(
      <BaseWrapper>
        <MemoryRouter initialEntries={["/dags/my_dag/runs/my_run?state=failed&run_type=manual"]}>
          <DetailsPanel tabs={[{ label: "Details", value: "details" }]} />
        </MemoryRouter>
      </BaseWrapper>,
    );

    const href = screen.getByRole("link", { name: "Details" }).getAttribute("href") ?? "";

    expect(Object.fromEntries(new URL(href, "http://localhost").searchParams)).toStrictEqual({
      run_type: "manual",
      state: "failed",
    });
  });
});
