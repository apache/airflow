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
import type { CSSProperties } from "react";

import {
  createSystem,
  defaultConfig,
  defineConfig,
  mergeConfigs,
  type SystemStyleObject,
} from "@chakra-ui/react";

import { floConfig } from "flo";

import type { Theme } from "openapi/requests/types.gen";

export const createTheme = (userTheme?: Theme) => {
  const userConfig = userTheme
    ? defineConfig({
        ...(userTheme.tokens !== undefined &&
          userTheme.tokens !== null && {
            theme: { tokens: userTheme.tokens },
          }),
        ...(userTheme.globalCss !== undefined &&
          userTheme.globalCss !== null && {
            globalCss: userTheme.globalCss as Record<string, SystemStyleObject>,
          }),
      })
    : undefined;

  const mergedConfig = userConfig
    ? mergeConfigs(defaultConfig, floConfig, userConfig)
    : mergeConfigs(defaultConfig, floConfig);

  return createSystem(mergedConfig);
};

export const defaultSystem = createTheme();

// Utility function to resolve CSS variables to their computed values
// See: https://github.com/chakra-ui/panda/discussions/2200
export const getComputedCSSVariableValue = (variable: string): string =>
  getComputedStyle(document.documentElement)
    .getPropertyValue(variable.slice(4, variable.length - 1))
    .trim();

// Returns ReactFlow style props using Chakra UI CSS variables
export const getReactFlowThemeStyle = (colorMode: "dark" | "light"): CSSProperties =>
  ({
    // Background
    "--xy-background-color":
      colorMode === "dark" ? "var(--chakra-colors-brand-950)" : "var(--chakra-colors-brand-50)",
    "--xy-background-pattern-color":
      colorMode === "dark" ? "var(--chakra-colors-gray-200)" : "var(--chakra-colors-gray-800)",

    // Controls
    "--xy-controls-button-background-color":
      colorMode === "dark" ? "var(--chakra-colors-gray-800)" : "var(--chakra-colors-white)",
    "--xy-controls-button-background-color-hover":
      colorMode === "dark" ? "var(--chakra-colors-gray-700)" : "var(--chakra-colors-gray-100)",

    // MiniMap
    "--xy-minimap-background-color": "var(--chakra-colors-bg)",
  }) as CSSProperties;
