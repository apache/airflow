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

import { calculateGraphLongestPath } from "./graphLongestPath";

describe("calculateGraphLongestPath", () => {
  const nodes = [
    { id: "A", type: "task" },
    { id: "B", type: "task" },
    { id: "C", type: "task" },
    { id: "D", type: "task" },
    { id: "X", type: "task" },
  ];

  const edges = [
    { source_id: "A", target_id: "B" },
    { source_id: "A", target_id: "C" },
    { source_id: "B", target_id: "D" },
    { source_id: "C", target_id: "D" },
  ];

  const durations = new Map([
    ["A", 2],
    ["B", 3],
    ["C", 6],
    ["D", 1],
  ]);

  it("finds a path using original dependency edges", () => {
    expect(calculateGraphLongestPath({ durations, edges, end: "D", nodes, start: "A" })).toEqual({
      duration: 9,
      path: ["A", "C", "D"],
      status: "found",
    });
  });

  it("reports unreachable tasks", () => {
    expect(calculateGraphLongestPath({ durations, edges, end: "X", nodes, start: "A" })).toEqual({
      status: "unreachable",
    });
  });

  it("reports missing history on a possible path", () => {
    const incomplete = new Map(durations);

    incomplete.delete("B");

    expect(calculateGraphLongestPath({ durations: incomplete, edges, end: "D", nodes, start: "A" })).toEqual({
      status: "missingHistory",
    });
  });

  it("handles nested task groups and join nodes", () => {
    expect(
      calculateGraphLongestPath({
        durations,
        edges: [
          { source_id: "A", target_id: "join" },
          { source_id: "join", target_id: "C" },
          { source_id: "C", target_id: "D" },
        ],
        end: "D",
        nodes: [
          { id: "A", type: "task" },
          {
            children: [
              { id: "join", type: "join" },
              { id: "C", type: "task" },
            ],
            id: "group",
            type: "task",
          },
          { id: "D", type: "task" },
        ],
        start: "A",
      }),
    ).toEqual({
      duration: 9,
      path: ["A", "join", "C", "D"],
      status: "found",
    });
  });
});
