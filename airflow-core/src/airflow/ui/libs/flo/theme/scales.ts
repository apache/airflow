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
import { defineSemanticTokens, defineTokens } from "@chakra-ui/react";

// The scales, declared at the values the UI uses today (Chakra 3.38 defaults). Each is Flo-owned from
// here on: a change to a scale is a change to how the whole UI looks.

export const spacing = defineTokens.spacing({
  "1": {
    value: "0.25rem",
  },
  "2": {
    value: "0.5rem",
  },
  "3": {
    value: "0.75rem",
  },
  "4": {
    value: "1rem",
  },
  "5": {
    value: "1.25rem",
  },
  "6": {
    value: "1.5rem",
  },
  "7": {
    value: "1.75rem",
  },
  "8": {
    value: "2rem",
  },
  "9": {
    value: "2.25rem",
  },
  "10": {
    value: "2.5rem",
  },
  "11": {
    value: "2.75rem",
  },
  "12": {
    value: "3rem",
  },
  "14": {
    value: "3.5rem",
  },
  "16": {
    value: "4rem",
  },
  "20": {
    value: "5rem",
  },
  "24": {
    value: "6rem",
  },
  "28": {
    value: "7rem",
  },
  "32": {
    value: "8rem",
  },
  "36": {
    value: "9rem",
  },
  "40": {
    value: "10rem",
  },
  "44": {
    value: "11rem",
  },
  "48": {
    value: "12rem",
  },
  "52": {
    value: "13rem",
  },
  "56": {
    value: "14rem",
  },
  "60": {
    value: "15rem",
  },
  "64": {
    value: "16rem",
  },
  "72": {
    value: "18rem",
  },
  "80": {
    value: "20rem",
  },
  "96": {
    value: "24rem",
  },
  "0.5": {
    value: "0.125rem",
  },
  "1.5": {
    value: "0.375rem",
  },
  "2.5": {
    value: "0.625rem",
  },
  "3.5": {
    value: "0.875rem",
  },
  "4.5": {
    value: "1.125rem",
  },
});

export const radii = defineTokens.radii({
  none: {
    value: "0",
  },
  "2xs": {
    value: "0.0625rem",
  },
  xs: {
    value: "0.125rem",
  },
  sm: {
    value: "0.25rem",
  },
  md: {
    value: "0.375rem",
  },
  lg: {
    value: "0.5rem",
  },
  xl: {
    value: "0.75rem",
  },
  "2xl": {
    value: "1rem",
  },
  "3xl": {
    value: "1.5rem",
  },
  "4xl": {
    value: "2rem",
  },
  full: {
    value: "9999px",
  },
});

export const semanticRadii = defineSemanticTokens.radii({
  l1: {
    value: "{radii.xs}",
  },
  l2: {
    value: "{radii.sm}",
  },
  l3: {
    value: "{radii.md}",
  },
});

export const fontSizes = defineTokens.fontSizes({
  "2xs": {
    value: "0.625rem",
  },
  xs: {
    value: "0.75rem",
  },
  sm: {
    value: "0.875rem",
  },
  md: {
    value: "1rem",
  },
  lg: {
    value: "1.125rem",
  },
  xl: {
    value: "1.25rem",
  },
  "2xl": {
    value: "1.5rem",
  },
  "3xl": {
    value: "1.875rem",
  },
  "4xl": {
    value: "2.25rem",
  },
  "5xl": {
    value: "3rem",
  },
  "6xl": {
    value: "3.75rem",
  },
  "7xl": {
    value: "4.5rem",
  },
  "8xl": {
    value: "6rem",
  },
  "9xl": {
    value: "8rem",
  },
});

export const lineHeights = defineTokens.lineHeights({
  shorter: {
    value: 1.25,
  },
  short: {
    value: 1.375,
  },
  moderate: {
    value: 1.5,
  },
  tall: {
    value: 1.625,
  },
  taller: {
    value: 2,
  },
});

export const shadows = defineSemanticTokens.shadows({
  xs: {
    value: {
      _light: "0px 1px 2px {colors.gray.900/10}, 0px 0px 1px {colors.gray.900/20}",
      _dark: "0px 1px 1px {black/64}, 0px 0px 1px inset {colors.gray.300/20}",
    },
  },
  sm: {
    value: {
      _light: "0px 2px 4px {colors.gray.900/10}, 0px 0px 1px {colors.gray.900/30}",
      _dark: "0px 2px 4px {black/64}, 0px 0px 1px inset {colors.gray.300/30}",
    },
  },
  md: {
    value: {
      _light: "0px 4px 8px {colors.gray.900/10}, 0px 0px 1px {colors.gray.900/30}",
      _dark: "0px 4px 8px {black/64}, 0px 0px 1px inset {colors.gray.300/30}",
    },
  },
  lg: {
    value: {
      _light: "0px 8px 16px {colors.gray.900/10}, 0px 0px 1px {colors.gray.900/30}",
      _dark: "0px 8px 16px {black/64}, 0px 0px 1px inset {colors.gray.300/30}",
    },
  },
  xl: {
    value: {
      _light: "0px 16px 24px {colors.gray.900/10}, 0px 0px 1px {colors.gray.900/30}",
      _dark: "0px 16px 24px {black/64}, 0px 0px 1px inset {colors.gray.300/30}",
    },
  },
  "2xl": {
    value: {
      _light: "0px 24px 40px {colors.gray.900/16}, 0px 0px 1px {colors.gray.900/30}",
      _dark: "0px 24px 40px {black/64}, 0px 0px 1px inset {colors.gray.300/30}",
    },
  },
  inner: {
    value: {
      _light: "inset 0 2px 4px 0 {black/5}",
      _dark: "inset 0 2px 4px 0 black",
    },
  },
  inset: {
    value: {
      _light: "inset 0 0 0 1px {black/5}",
      _dark: "inset 0 0 0 1px {colors.gray.300/5}",
    },
  },
});
