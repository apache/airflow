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
import { defineSemanticTokens } from "@chakra-ui/react";

const generateSemanticTokens = (color: string, darkContrast: string = "white") => ({
  solid: { value: `{colors.${color}.600}` },
  contrast: { value: { _light: "white", _dark: darkContrast } },
  fg: { value: { _light: `{colors.${color}.800}`, _dark: `{colors.${color}.200}` } },
  muted: { value: { _light: `{colors.${color}.200}`, _dark: `{colors.${color}.800}` } },
  subtle: { value: { _light: `{colors.${color}.100}`, _dark: `{colors.${color}.900}` } },
  emphasized: { value: { _light: `{colors.${color}.300}`, _dark: `{colors.${color}.700}` } },
  focusRing: { value: { _light: `{colors.${color}.800}`, _dark: `{colors.${color}.200}` } },
});

// Semantic colors: brand, generic states, Airflow task states, and the Tailwind palettes.
export const semanticColors = defineSemanticTokens.colors({
  // Brand colors for consistent theming
  brand: generateSemanticTokens("brand"),
  // GENERIC STATE
  danger: generateSemanticTokens("red"),
  info: generateSemanticTokens("blue"),
  warning: generateSemanticTokens("amber"),
  error: generateSemanticTokens("red"),
  // AIRFLOW TASK STATE
  active: generateSemanticTokens("blue"),
  success: generateSemanticTokens("green"),
  failed: generateSemanticTokens("red"),
  queued: generateSemanticTokens("stone"),
  skipped: generateSemanticTokens("pink"),
  up_for_reschedule: generateSemanticTokens("sky"),
  up_for_retry: generateSemanticTokens("yellow"),
  upstream_failed: generateSemanticTokens("amber"),
  running: generateSemanticTokens("cyan"),
  restarting: generateSemanticTokens("violet"),
  deferred: generateSemanticTokens("purple"),
  awaiting_input: generateSemanticTokens("orange"),
  scheduled: generateSemanticTokens("zinc"),
  none: generateSemanticTokens("gray"),
  no_status: generateSemanticTokens("gray"),
  removed: generateSemanticTokens("slate"),
  // TAILWIND 4.0 COLORS
  red: generateSemanticTokens("red"),
  orange: generateSemanticTokens("orange"),
  amber: generateSemanticTokens("amber"),
  yellow: generateSemanticTokens("yellow"),
  lime: generateSemanticTokens("lime"),
  green: generateSemanticTokens("green"),
  emerald: generateSemanticTokens("emerald"),
  teal: generateSemanticTokens("teal"),
  cyan: generateSemanticTokens("cyan"),
  sky: generateSemanticTokens("sky"),
  blue: generateSemanticTokens("blue"),
  indigo: generateSemanticTokens("indigo"),
  violet: generateSemanticTokens("violet"),
  purple: generateSemanticTokens("purple"),
  fuchsia: generateSemanticTokens("fuchsia"),
  pink: generateSemanticTokens("pink"),
  rose: generateSemanticTokens("rose"),
  slate: generateSemanticTokens("slate"),
  gray: generateSemanticTokens("gray"),
  zinc: generateSemanticTokens("zinc"),
  neutral: generateSemanticTokens("neutral"),
  stone: generateSemanticTokens("stone"),
});
