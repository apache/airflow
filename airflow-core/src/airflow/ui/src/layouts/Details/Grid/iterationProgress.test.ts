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
import { describe, expect, it } from "vitest";

import { buildIterationPieBackground } from "./iterationProgress";

describe("buildIterationPieBackground", () => {
  it("fills the pie with the succeeded, skipped and failed shares in that order", () => {
    expect(buildIterationPieBackground({ failed: 1, skipped: 1, succeeded: 2, total: 8 })).toBe(
      "conic-gradient(" +
        "var(--chakra-colors-success-solid) 0 25%, " +
        "var(--chakra-colors-skipped-solid) 25% 37.5%, " +
        "var(--chakra-colors-failed-solid) 37.5% 50%, " +
        "var(--chakra-colors-bg-emphasized) 50% 100%)",
    );
  });

  it.each([null, 0])("leaves the pie empty while the total is %s", (total) => {
    expect(buildIterationPieBackground({ failed: 0, skipped: 0, succeeded: 3, total })).toBe(
      "var(--chakra-colors-bg-emphasized)",
    );
  });
});
