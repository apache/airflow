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
import * as chakra from "@chakra-ui/react";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

import * as flo from "./index";

type Override = { rules?: Record<string, unknown> };

// The lint rule's list of owned names, as .oxlintrc.json sets it. The config is read as plain JSON.
const ownedInLint = (): Array<string> => {
  const configFile = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../.oxlintrc.json");
  const config = JSON.parse(readFileSync(configFile, "utf8")) as {
    overrides: Array<Override>;
  };
  const setting = config.overrides
    .map((override) => override.rules?.["airflow/flo-boundary"])
    .find((rule) => rule !== undefined) as [string, { owned: Array<string> }];

  return [...setting[1].owned].sort();
};

describe("Flo's barrel", () => {
  it("passes Chakra's exports through unchanged, and lint owns exactly those", () => {
    const passedThrough = Object.keys(flo)
      .filter(
        (name) => name in chakra && flo[name as keyof typeof flo] === chakra[name as keyof typeof chakra],
      )
      .sort();

    expect(passedThrough).toEqual(ownedInLint());
  });
});
