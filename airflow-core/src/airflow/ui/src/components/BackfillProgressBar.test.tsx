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
import { render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import type * as Sdk from "openapi/requests/sdk.gen";

import i18n from "src/i18n/config";
import type * as Utils from "src/utils";
import { Wrapper } from "src/utils/Wrapper";

import { BackfillProgressBar } from "./BackfillProgressBar";

const { getBackfillProgress, mockProgress } = vi.hoisted(() => {
  const progress = { current: { failed: 0, success: 0, total: 0 } };

  return {
    getBackfillProgress: vi.fn(() => Promise.resolve({ data: progress.current })),
    mockProgress: progress,
  };
});

vi.mock("openapi/requests/sdk.gen", async (importOriginal) => ({
  ...(await importOriginal<typeof Sdk>()),
  getBackfillProgress,
}));

vi.mock("src/utils", async (importOriginal) => ({
  ...(await importOriginal<typeof Utils>()),
  useAutoRefresh: () => 20,
}));

afterEach(() => {
  mockProgress.current = { failed: 0, success: 0, total: 0 };
  getBackfillProgress.mockClear();
});

describe("BackfillProgressBar", () => {
  it("shows finished over total runs", async () => {
    mockProgress.current = { failed: 1, success: 3, total: 7 };

    render(<BackfillProgressBar backfillId={1} />, { wrapper: Wrapper });

    expect(await screen.findByText("4/7")).toBeInTheDocument();
    expect(
      screen.getByText(
        i18n.t("backfill.progressSummary", { failed: 1, ns: "components", remaining: 3, success: 3 }),
      ),
    ).toBeInTheDocument();
    expect(getBackfillProgress).toHaveBeenCalledWith(expect.objectContaining({ path: { backfill_id: 1 } }));
  });

  it("renders nothing when the backfill has created no runs", async () => {
    const { container } = render(<BackfillProgressBar backfillId={1} />, { wrapper: Wrapper });

    await waitFor(() => expect(getBackfillProgress).toHaveBeenCalled());
    expect(container).toBeEmptyDOMElement();
  });

  it("refreshes the counts while shown", async () => {
    mockProgress.current = { failed: 0, success: 0, total: 1 };

    render(<BackfillProgressBar backfillId={1} />, { wrapper: Wrapper });
    await screen.findByText("0/1");

    mockProgress.current = { failed: 0, success: 1, total: 1 };

    expect(await screen.findByText("1/1")).toBeInTheDocument();
  });
});
