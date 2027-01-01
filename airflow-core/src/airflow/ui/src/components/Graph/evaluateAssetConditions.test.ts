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

import { evaluateAssetConditions } from "./evaluateAssetConditions";

// The dependency graph the API returns for `schedule=(a & b) | c`, next to another Dag
// scheduled on `a | b` whose gate must be left alone.
const OR_GATE = "dag:consumer-or-gate-0";
const AND_GATE = "dag:consumer-or-gate-0-and-gate-0";
const OTHER_GATE = "dag:other-or-gate-0";

const nodes = [
  { id: "dag:consumer", type: "dag" },
  { id: "dag:other", type: "dag" },
  { asset_condition_type: "or-gate" as const, id: OR_GATE, type: "asset-condition" },
  { asset_condition_type: "and-gate" as const, id: AND_GATE, type: "asset-condition" },
  { asset_condition_type: "or-gate" as const, id: OTHER_GATE, type: "asset-condition" },
  { id: "asset:1", type: "asset" },
  { id: "asset:2", type: "asset" },
  { id: "asset:3", type: "asset" },
];

const edges = [
  { source_id: OR_GATE, target_id: "dag:consumer" },
  { source_id: "asset:3", target_id: OR_GATE },
  { source_id: AND_GATE, target_id: OR_GATE },
  { source_id: "asset:1", target_id: AND_GATE },
  { source_id: "asset:2", target_id: AND_GATE },
  { source_id: OTHER_GATE, target_id: "dag:other" },
  { source_id: "asset:1", target_id: OTHER_GATE },
  { source_id: "asset:2", target_id: OTHER_GATE },
];

const evaluate = (metIds: Array<string>) =>
  evaluateAssetConditions({
    dagNodeId: "dag:consumer",
    edges,
    isMet: (nodeId) => metIds.includes(nodeId),
    nodes,
  });

describe("evaluateAssetConditions", () => {
  it.each([
    {
      and: { met: 0, satisfied: false, total: 2 },
      met: [],
      or: { met: 0, satisfied: false, total: 2 },
      used: [],
    },
    {
      and: { met: 1, satisfied: false, total: 2 },
      met: ["asset:1"],
      or: { met: 0, satisfied: false, total: 2 },
      used: ["asset:1-dag:consumer-or-gate-0-and-gate-0"],
    },
    {
      and: { met: 2, satisfied: true, total: 2 },
      met: ["asset:1", "asset:2"],
      or: { met: 1, satisfied: true, total: 2 },
      used: [
        "dag:consumer-or-gate-0-dag:consumer",
        "dag:consumer-or-gate-0-and-gate-0-dag:consumer-or-gate-0",
        "asset:1-dag:consumer-or-gate-0-and-gate-0",
        "asset:2-dag:consumer-or-gate-0-and-gate-0",
      ],
    },
    {
      and: { met: 0, satisfied: false, total: 2 },
      met: ["asset:3"],
      or: { met: 1, satisfied: true, total: 2 },
      used: ["dag:consumer-or-gate-0-dag:consumer", "asset:3-dag:consumer-or-gate-0"],
    },
    {
      and: { met: 2, satisfied: true, total: 2 },
      met: ["asset:1", "asset:2", "asset:3"],
      or: { met: 2, satisfied: true, total: 2 },
      used: [
        "dag:consumer-or-gate-0-dag:consumer",
        "asset:3-dag:consumer-or-gate-0",
        "dag:consumer-or-gate-0-and-gate-0-dag:consumer-or-gate-0",
        "asset:1-dag:consumer-or-gate-0-and-gate-0",
        "asset:2-dag:consumer-or-gate-0-and-gate-0",
      ],
    },
  ])("counts (a & b) | c with $met met", ({ and, met, or, used }) => {
    const result = evaluate(met);

    expect(result).toBeDefined();

    const { conditions, usedEdgeIds } = result ?? { conditions: new Map(), usedEdgeIds: new Set() };

    expect(conditions.get(AND_GATE)).toEqual(and);
    expect(conditions.get(OR_GATE)).toEqual(or);
    expect([...usedEdgeIds].sort()).toEqual([...used].sort());
  });

  it("leaves the conditions of other Dags out", () => {
    const result = evaluate(["asset:1"]);

    expect(result?.conditions.has(OTHER_GATE)).toBe(false);
    expect(result?.usedEdgeIds.has(`asset:1-${OTHER_GATE}`)).toBe(false);
  });

  it("fades the paths upstream of the inputs that met nothing", () => {
    const result = evaluateAssetConditions({
      dagNodeId: "dag:consumer",
      edges: [
        ...edges,
        { source_id: "dag:make_a", target_id: "asset:1" },
        { source_id: "dag:make_bc", target_id: "asset:2" },
        { source_id: "dag:make_bc", target_id: "asset:3" },
      ],
      isMet: (nodeId) => nodeId === "asset:3",
      nodes: [...nodes, { id: "dag:make_a", type: "dag" }, { id: "dag:make_bc", type: "dag" }],
    });

    expect([...(result?.fadedNodeIds ?? [])].sort()).toEqual(["asset:1", "asset:2", "dag:make_a"]);
    expect([...(result?.fadedEdgeIds ?? [])].sort()).toEqual(
      [
        `asset:1-${AND_GATE}`,
        `asset:2-${AND_GATE}`,
        `${AND_GATE}-${OR_GATE}`,
        "dag:make_a-asset:1",
        "dag:make_bc-asset:2",
      ].sort(),
    );
    expect(result?.usedEdgeIds.has("dag:make_bc-asset:3")).toBe(true);
  });

  it("fades nothing while no input is met", () => {
    const result = evaluate([]);

    expect(result?.fadedNodeIds.size).toBe(0);
    expect(result?.fadedEdgeIds.size).toBe(0);
  });

  it("gives no status when a condition takes an asset alias", () => {
    const result = evaluateAssetConditions({
      dagNodeId: "dag:consumer",
      edges: [...edges, { source_id: "asset-alias:orders", target_id: AND_GATE }],
      isMet: () => true,
      nodes: [...nodes, { id: "asset-alias:orders", type: "asset-alias" }],
    });

    expect(result).toBeUndefined();
  });
});
