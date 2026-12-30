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

import { formatIterationProgress, getIterationProgressStates } from "./iterationProgress";

describe("formatIterationProgress", () => {
  it.each([
    { expected: "1,240/30,000", total: 30_000 },
    { expected: "1,240", total: null },
  ])("formats the indexed tasks done as $expected", ({ expected, total }) => {
    expect(formatIterationProgress({ failed: 1, skipped: 2, succeeded: 1237, total }, "en")).toBe(expected);
  });
});

describe("getIterationProgressStates", () => {
  it("counts the indexed tasks still to do as the remainder of the total", () => {
    expect(getIterationProgressStates({ failed: 1, skipped: 2, succeeded: 7, total: 30 })).toStrictEqual({
      failed: 1,
      none: 20,
      skipped: 2,
      success: 7,
    });
  });

  it("gives no states while the total is unknown", () => {
    expect(getIterationProgressStates({ failed: 1, skipped: 2, succeeded: 7, total: null })).toStrictEqual(
      {},
    );
  });

  it("never counts a negative remainder", () => {
    expect(getIterationProgressStates({ failed: 0, skipped: 0, succeeded: 5, total: 3 }).none).toBe(0);
  });
});
