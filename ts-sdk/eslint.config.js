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

import js from "@eslint/js";
import tseslint from "typescript-eslint";

const NO_DOUBLE_CAST = {
  selector: "TSAsExpression > TSAsExpression.expression > TSUnknownKeyword.typeAnnotation",
  message:
    "`as unknown as` turns type checking off. Use a single `as`, or in tests `fakeOf` (tests/helpers/casts.ts) or `@ts-expect-error`.",
};

const NO_CAST_TO_NEVER = {
  selector: "TSAsExpression > TSNeverKeyword.typeAnnotation",
  message:
    "`as never` turns type checking off. Use `@ts-expect-error` for input TypeScript should reject, or `fakeOf` for a partial stand-in.",
};

export default tseslint.config(
  {
    ignores: ["dist/**", "node_modules/**", "coverage/**", "src/generated/**"],
  },
  js.configs.recommended,
  ...tseslint.configs.recommended,
  {
    files: ["api-docs/**/*.ts", "src/**/*.ts", "tests/**/*.ts"],
    rules: {
      "@typescript-eslint/no-explicit-any": "error",
      "@typescript-eslint/no-unused-vars": [
        "error",
        { argsIgnorePattern: "^_" },
      ],
      "no-restricted-syntax": ["error", NO_DOUBLE_CAST],
    },
  },
  {
    files: ["tests/**/*.ts"],
    rules: {
      "no-restricted-syntax": ["error", NO_DOUBLE_CAST, NO_CAST_TO_NEVER],
    },
  },
  {
    // These reach into private state that has no test seam yet.
    files: ["tests/coordinator/comm-channel.test.ts", "tests/coordinator/log-channel.test.ts"],
    rules: { "no-restricted-syntax": "off" },
  },
);
