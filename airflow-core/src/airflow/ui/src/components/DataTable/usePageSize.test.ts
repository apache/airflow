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
import { describe, expect, it, vi } from "vitest";

import { useConfig } from "src/queries/useConfig";

import { clampPageSize, usePageSize } from "./usePageSize";

vi.mock("src/queries/useConfig", () => ({
  useConfig: vi.fn(),
}));

const mockUseConfig = vi.mocked(useConfig);

const configWith = (values: Record<string, number | undefined>) =>
  mockUseConfig.mockImplementation((key: string) => values[key]);

describe("clampPageSize", () => {
  it("keeps a page size below the maximum", () => {
    expect(clampPageSize(50, 100)).toBe(50);
  });

  it("clamps a page size above the maximum", () => {
    expect(clampPageSize(200, 100)).toBe(100);
  });

  it("keeps the page size when the maximum is undefined", () => {
    expect(clampPageSize(200, undefined)).toBe(200);
  });

  it("keeps the page size when the maximum is not positive", () => {
    expect(clampPageSize(200, 0)).toBe(200);
  });
});

describe("usePageSize", () => {
  it("returns the fallback page limit when it is below the maximum", () => {
    configWith({ fallback_page_limit: 50, maximum_page_limit: 100 });

    const { result } = renderHook(() => usePageSize());

    expect(result.current).toBe(50);
  });

  it("clamps the fallback page limit to the maximum", () => {
    configWith({ fallback_page_limit: 200, maximum_page_limit: 100 });

    const { result } = renderHook(() => usePageSize());

    expect(result.current).toBe(100);
  });

  it("uses the fallback when the config is not loaded yet", () => {
    configWith({ fallback_page_limit: undefined, maximum_page_limit: undefined });

    const { result } = renderHook(() => usePageSize());

    expect(result.current).toBe(100);
  });
});
