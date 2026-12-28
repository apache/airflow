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

import { calculateAverageTaskDurations } from "./historicalTaskDurations";

describe("calculateAverageTaskDurations", () => {
  const sample = {
    dag_version_number: 1,
    max_end_date: "2026-01-01T10:00:10Z",
    min_start_date: "2026-01-01T10:00:00Z",
    state: "success",
    task_id: "A",
  };

  it("calculates average duration in seconds", () => {
    const result = calculateAverageTaskDurations(
      [
        sample,
        {
          ...sample,
          max_end_date: "2026-01-01T10:00:30Z",
        },
      ],
      1,
    );

    expect(result.get("A")).toBe(20);
  });

  it("ignores failed tasks", () => {
    const result = calculateAverageTaskDurations([{ ...sample, state: "failed" }], 1);

    expect(result.size).toBe(0);
  });

  it("ignores missing dates", () => {
    const result = calculateAverageTaskDurations([{ ...sample, max_end_date: null }], 1);

    expect(result.size).toBe(0);
  });

  it("ignores invalid dates", () => {
    const result = calculateAverageTaskDurations([{ ...sample, max_end_date: "invalid" }], 1);

    expect(result.size).toBe(0);
  });

  it("ignores other DAG versions", () => {
    const result = calculateAverageTaskDurations([{ ...sample, dag_version_number: 2 }], 1);

    expect(result.size).toBe(0);
  });
});
