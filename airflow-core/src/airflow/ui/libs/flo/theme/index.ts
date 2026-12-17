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
import { defineConfig, type SystemConfig } from "@chakra-ui/react";

import { buttonRecipe } from "../button";
import { colors } from "./colors";
import { recipes, slotRecipes } from "./recipes";
import { semanticColors } from "./semanticColors";

/** Flo's part of the system: the tokens and the recipes, with the recipe of each component Flo wraps from its
 * own folder. The app merges it after Chakra's config. */
export const floConfig: SystemConfig = defineConfig({
  theme: {
    recipes: { ...recipes, button: buttonRecipe },
    semanticTokens: { colors: semanticColors },
    slotRecipes,
    tokens: { colors },
  },
});
