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

import { noRawStyleValues } from "./no-raw-style-values.js";

RuleTester.describe = describe;
RuleTester.it = it;

const ruleTester = new RuleTester({ languageOptions: { parserOptions: { lang: "tsx" } } });

const filename = `${process.cwd()}/src/pages/Dag/Header.tsx`;
const exemptions = [
  { exemptions: { "src/pages/Dag/Header.tsx": { "13px": 1, "#ff0000": 1 } }, root: process.cwd() },
];

ruleTester.run("no-raw-style-values", noRawStyleValues, {
  invalid: [
    { code: '<Box color="#00ff00" />;', errors: [{ messageId: "rawValue" }], filename },
    { code: "<Box bg={`rgb(0, 0, 0)`} />;", errors: [{ messageId: "rawValue" }], filename },
    { code: '<Box p="12px" />;', errors: [{ messageId: "rawValue" }], filename },
    { code: "<Box borderRadius={4} />;", errors: [{ messageId: "rawValue" }], filename },
    { code: '<Text fontSize="14px" />;', errors: [{ messageId: "rawValue" }], filename },
    { code: '<Box css={{ "& svg": { color: "#123" } }} />;', errors: [{ messageId: "rawValue" }], filename },
    { code: 'const style = { marginTop: "1.5rem" };', errors: [{ messageId: "rawValue" }], filename },
    { code: "<Box p={13} />;", errors: [{ messageId: "rawValue" }], filename },
    // The exemption covers one #ff0000; a second one is new.
    {
      code: '<><Box color="#ff0000" /><Box color="#ff0000" /></>;',
      errors: [{ messageId: "rawValue" }],
      filename,
      options: exemptions,
    },
  ],
  valid: [
    { code: '<Box color="fg.muted" p={2} borderRadius="md" fontSize="sm" />;', filename },
    { code: '<Link href="#add" />;', filename },
    { code: '<Box p="0" m="auto" />;', filename },
    { code: '<Box color="#ff0000" fontSize="13px" />;', filename, options: exemptions },
    {
      code: 'export const brand = { 500: { value: "#123456" } };',
      filename: `${process.cwd()}/libs/flo/tokens/colors.ts`,
    },
  ],
});
