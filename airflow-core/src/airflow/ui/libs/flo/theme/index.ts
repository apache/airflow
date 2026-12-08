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
import { defineConfig, type SystemConfig, type SystemStyleObject } from "@chakra-ui/react";

import { buttonRecipe } from "../button";
import { colors } from "./colors";
import { fontSizes, lineHeights, radii, semanticRadii, shadows, spacing } from "./scales";
import { semanticColors } from "./semanticColors";

/** Flo's part of the system: the tokens, the scales and the recipes of the components Flo owns. The app
 * merges it after Chakra's config. */
export const floConfig: SystemConfig = defineConfig({
  theme: {
    recipes: { button: buttonRecipe },
    semanticTokens: { colors: semanticColors, radii: semanticRadii, shadows },
    tokens: { colors, fontSizes, lineHeights, radii, spacing },
  },
});

/** A deployment's theme, as an Airflow deployment configures it. */
export type FloDeploymentTheme = {
  readonly globalCss?: Record<string, Record<string, unknown>> | null;
  readonly tokens?: Record<string, unknown> | null;
};

/** A deployment's theme as config. The app merges it last, so it overrides everything else. */
export const floDeploymentConfig = (theme: FloDeploymentTheme): SystemConfig =>
  defineConfig({
    ...(theme.tokens !== undefined && {
      theme: { tokens: theme.tokens as Record<string, unknown> },
    }),
    ...(theme.globalCss !== undefined && {
      globalCss: theme.globalCss as Record<string, SystemStyleObject>,
    }),
  });
