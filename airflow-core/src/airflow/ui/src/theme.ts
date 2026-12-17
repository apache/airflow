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
/* eslint-disable perfectionist/sort-objects */
import type { CSSProperties } from "react";

import {
  createSystem,
  defaultConfig,
  defineConfig,
  mergeConfigs,
  type SystemStyleObject,
  type ThemingConfig,
} from "@chakra-ui/react";

import { floConfig } from "flo";

import type { Theme } from "openapi/requests/types.gen";

const defaultAirflowTheme: ThemingConfig = {
  recipes: {
    // IconButton in Chakra v3 uses the button recipe (it is a Button with px/py:0).
    // Overriding defaultVariants here sets the default size for both Button and IconButton.
    button: {
      base: {
        colorPalette: "brand",
      },
      defaultVariants: { size: "sm" } as Record<string, string>,
    },
  },
  slotRecipes: {
    // Nearly all dialogs in the app use size="xl"; make it the default.
    dialog: {
      slots: [],
      base: {
        body: { padding: 4 },
        // Chakra's recipe floats the close button over the content; ours sits inside
        // the flex header instead, so it must lay out in flow or it overlaps header
        // content such as the import-error search bar.
        closeTrigger: { position: "static" },
        // Chakra defaults the content to `bg.panel`, which resolves to gray.950 in
        // dark mode — far darker than the page. Use the standard background so a
        // dialog sits at the same level as everything else.
        content: { bg: "bg" },
        // Sized dialogs are `width: 100%` under a `maxW` cap, so below that cap they run
        // edge to edge. Inset the positioner (the same lever Chakra's own `cover` size
        // uses) to keep a gutter on narrow viewports.
        positioner: { paddingInline: 4 },
        // Only rendered when a dialog actually has footer content, so the rule doubles
        // as "separate the actions from the body whenever actions exist".
        footer: { borderTopColor: "border", borderTopWidth: "1px", paddingX: 4, paddingY: 3 },
        // Mirror the Nav sidebar so the header reads as chrome rather than content.
        // `inherit` keeps the tinted band inside the content's rounded top corners.
        header: { bg: "brand.muted", borderTopRadius: "inherit", paddingX: 4, paddingY: 3 },
        title: { fontSize: "lg" },
      },
      variants: {
        size: {
          // `cover` and `full` are meant to reach the viewport edges, so they opt out
          // of the gutter (`cover` keeps the inset its own variant already defines).
          cover: { positioner: { paddingInline: 10 } },
          full: { positioner: { paddingInline: 0 } },
        },
      },
      defaultVariants: { size: "xl" } as Record<string, string>,
    },
    checkbox: {
      slots: [],
      base: {
        root: {
          colorPalette: "brand",
        },
      },
      defaultVariants: { size: "sm" } as Record<string, string>,
    },
    select: {
      slots: [],
      defaultVariants: { size: "sm" } as Record<string, string>,
    },
    switch: {
      slots: [],
      base: {
        control: {
          shadow: "inset 0 0 0px 1px var(--shadow-color)",
          shadowColor: { _dark: "gray.500", _light: "gray.400" },
        },
      },
      defaultVariants: { size: "sm" } as Record<string, string>,
    },
    // size="sm" gives px/py:2 on cell and columnHeader vs px/py:3 for "md".
    table: {
      slots: [],
      defaultVariants: { size: "sm" } as Record<string, string>,
    },
  },
};

export const createTheme = (userTheme?: Theme) => {
  const defaultAirflowConfig = defineConfig({ theme: defaultAirflowTheme });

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
    ? mergeConfigs(defaultConfig, floConfig, defaultAirflowConfig, userConfig)
    : mergeConfigs(defaultConfig, floConfig, defaultAirflowConfig);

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
