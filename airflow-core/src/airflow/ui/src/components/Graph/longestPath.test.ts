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

import { findLongestPath } from "./longestPath";

describe("findLongestPath", () => {
  const tasks = [
    { duration: 2, id: "A" },
    { duration: 3, id: "B" },
    { duration: 6, id: "C" },
    { duration: 1, id: "D" },
  ];

  const edges = [
    { source: "A", target: "B" },
    { source: "A", target: "C" },
    { source: "B", target: "D" },
    { source: "C", target: "D" },
  ];

  it("finds the longest weighted path", () => {
    expect(findLongestPath({ edges, end: "D", start: "A", tasks })).toEqual({
      duration: 9,
      path: ["A", "C", "D"],
    });
  });

  it("handles unreachable tasks", () => {
    expect(findLongestPath({ edges, end: "A", start: "D", tasks })).toBeUndefined();
  });

  it("handles unknown tasks", () => {
    expect(findLongestPath({ edges, end: "D", start: "X", tasks })).toBeUndefined();
  });

  it("handles cyclic graphs", () => {
    expect(
      findLongestPath({ edges: [...edges, { source: "D", target: "A" }], end: "D", start: "A", tasks }),
    ).toBeUndefined();
  });
});
