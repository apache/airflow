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
import { RuleTester } from "oxlint/plugins-dev";
import { describe, it } from "vitest";

import { floBoundary } from "./flo-boundary.js";

RuleTester.describe = describe;
RuleTester.it = it;

const ruleTester = new RuleTester({ languageOptions: { parserOptions: { lang: "tsx" } } });

const app = "/ui/src/pages/Dag/Header.tsx";
const flo = "/ui/libs/flo/button/index.ts";
const owned = [{ namespaceImportAllowedIn: ["src/utils/registerPluginDependencies.ts"], owned: ["Button"] }];

ruleTester.run("flo-boundary", floBoundary, {
  invalid: [
    { code: 'import { Button } from "flo/button";', errors: [{ messageId: "deepImport" }], filename: app },
    {
      code: 'import { x } from "../../../libs/flo/theme";',
      errors: [{ messageId: "deepImport" }],
      filename: app,
    },
    {
      code: 'import { Time } from "src/components/Time";',
      errors: [{ messageId: "appImport" }],
      filename: flo,
    },
    {
      code: 'import type { Theme } from "openapi/requests/types.gen";',
      errors: [{ messageId: "appImport" }],
      filename: flo,
    },
    { code: 'import { x } from "../../../src/theme";', errors: [{ messageId: "appImport" }], filename: flo },
    {
      code: 'import { Box, Button, type ButtonProps } from "@chakra-ui/react";',
      errors: [{ messageId: "ownedByFlo" }, { messageId: "ownedByFlo" }],
      filename: app,
      options: owned,
    },
    {
      code: 'export { Button } from "@chakra-ui/react";',
      errors: [{ messageId: "ownedByFlo" }],
      filename: app,
      options: owned,
    },
    {
      code: 'import * as Chakra from "@chakra-ui/react";',
      errors: [{ messageId: "namespaceImport" }],
      filename: app,
      options: owned,
    },
    {
      code: 'import { Button } from "@chakra-ui/react/button";',
      errors: [{ messageId: "ownedByFlo" }],
      filename: app,
      options: owned,
    },
    {
      code: 'export * from "@chakra-ui/react";',
      errors: [{ messageId: "namespaceImport" }],
      filename: app,
      options: owned,
    },
    {
      code: 'const chakra = import("@chakra-ui/react");',
      errors: [{ messageId: "namespaceImport" }],
      filename: app,
      options: owned,
    },
    {
      code: 'type Props = import("@chakra-ui/react").ButtonProps;',
      errors: [{ messageId: "ownedByFlo" }],
      filename: app,
      options: owned,
    },
    { code: 'import { floConfig } from "libs/flo";', errors: [{ messageId: "deepImport" }], filename: app },
    {
      code: 'const theme = import("../../../libs/flo/theme");',
      errors: [{ messageId: "deepImport" }],
      filename: app,
    },
    {
      code: 'type Theme = import("../../../libs/flo/theme").FloDeploymentTheme;',
      errors: [{ messageId: "deepImport" }],
      filename: app,
    },
    {
      code: 'import type { DagRunType } from "openapi-gen/requests/types.gen";',
      errors: [{ messageId: "appImport" }],
      filename: flo,
    },
    {
      code: 'const client = import("src/queryClient");',
      errors: [{ messageId: "appImport" }],
      filename: flo,
    },
    {
      code: 'type Chakra = typeof import("@chakra-ui/react");',
      errors: [{ messageId: "namespaceImport" }],
      filename: app,
      options: owned,
    },
    {
      code: 'export * from "@chakra-ui/react/button";',
      errors: [{ messageId: "namespaceImport" }],
      filename: app,
      options: owned,
    },
  ],
  valid: [
    {
      code: 'import { createListCollection } from "@chakra-ui/react/collection";',
      filename: app,
      options: owned,
    },
    { code: 'type Props = import("@chakra-ui/react").IconButtonProps;', filename: app, options: owned },
    { code: 'const page = import("src/pages/Dag/Dag");', filename: app, options: owned },
    { code: "export const answer = 42;", filename: app, options: owned },
    { code: 'export * from "@chakra-ui/react/collection";', filename: app, options: owned },
    { code: 'type Props = import("@chakra-ui/react").ButtonProps;', filename: flo, options: owned },
    { code: 'import { Button } from "flo";', filename: app },
    { code: 'import { Box, Button } from "@chakra-ui/react";', filename: app },
    { code: 'import { Box, IconButton } from "@chakra-ui/react";', filename: app, options: owned },
    { code: 'import { Button } from "@chakra-ui/react";', filename: flo, options: owned },
    { code: 'import { buttonRecipe } from "../recipes/button";', filename: flo },
    {
      code: 'import * as Chakra from "@chakra-ui/react";',
      filename: "/ui/src/utils/registerPluginDependencies.ts",
      options: owned,
    },
  ],
});
