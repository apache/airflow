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
import { describe, expect, it } from "vitest";

import { createTheme } from "./theme";

describe("createTheme", () => {
  it("includes Flo's tokens, semantic tokens, recipes and slot recipes", () => {
    const system = createTheme();

    expect(system.token("colors.brand.500")).toBeDefined();
    expect(system.token("colors.brand.solid")).toBeDefined();
    expect(system.getRecipe("button")).toMatchObject({ defaultVariants: { size: "sm" } });
    expect(system.getSlotRecipe("dialog")).toMatchObject({ defaultVariants: { size: "xl" } });
  });

  it("skips a deployment theme's null tokens", () => {
    expect(() => createTheme({ tokens: null })).not.toThrow();
  });

  it("keeps the default global CSS when a deployment theme's global CSS is null", () => {
    expect(createTheme({ globalCss: null }).getGlobalCss()).toEqual(createTheme().getGlobalCss());
  });

  it("merges a deployment theme's tokens over the default theme", () => {
    const system = createTheme({
      tokens: { colors: { brand: { "500": { value: "oklch(0.5 0.1 250)" } } } },
    });

    expect(system.token("colors.brand.500")).toBe("oklch(0.5 0.1 250)");
  });
});
