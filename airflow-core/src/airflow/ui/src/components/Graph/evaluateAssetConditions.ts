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

export type AssetConditionStatus = {
  met: number;
  satisfied: boolean;
  total: number;
};

type ConditionGraphNode = {
  asset_condition_type?: "and-gate" | "or-gate" | null;
  id: string;
  type?: string;
};

type ConditionGraphEdge = {
  source_id: string;
  target_id: string;
};

type Props = {
  readonly dagNodeId: string;
  readonly edges: Array<ConditionGraphEdge>;
  readonly isMet: (nodeId: string) => boolean;
  readonly nodes: Array<ConditionGraphNode>;
};

/**
 * Evaluate the All/Any gates that schedule one Dag.
 *
 * Returns each gate's met/total input count and the edges that satisfied a gate, keyed as
 * "source-target", including the paths leading up to each met input. The nodes and edges upstream
 * of the conditions that met nothing come back as faded; nothing fades while no input is met.
 * Gates of other Dags in the same dependency graph are left out. Returns
 * undefined when a condition takes an asset alias: events don't say which alias they came
 * through, so its count would be wrong.
 */
export const evaluateAssetConditions = ({ dagNodeId, edges, isMet, nodes }: Props) => {
  const gates = new Map(
    nodes.filter((node) => node.type === "asset-condition").map((node) => [node.id, node]),
  );
  const inputsByTarget = new Map<string, Array<string>>();

  edges.forEach((edge) => {
    inputsByTarget.set(edge.target_id, [...(inputsByTarget.get(edge.target_id) ?? []), edge.source_id]);
  });

  const satisfiedByGate = new Map<string, boolean>();
  const isSatisfied = (nodeId: string): boolean => {
    const gate = gates.get(nodeId);

    if (gate === undefined) {
      return isMet(nodeId);
    }

    const cached = satisfiedByGate.get(nodeId);

    if (cached !== undefined) {
      return cached;
    }

    const results = (inputsByTarget.get(nodeId) ?? []).map(isSatisfied);
    const satisfied =
      gate.asset_condition_type === "and-gate"
        ? results.length > 0 && results.every(Boolean)
        : results.some(Boolean);

    satisfiedByGate.set(nodeId, satisfied);

    return satisfied;
  };

  const nodeTypes = new Map(nodes.map((node) => [node.id, node.type]));
  const conditions = new Map<string, AssetConditionStatus>();
  const usedEdgeIds = new Set<string>();

  const conditionInputIds = new Set<string>();

  const visitGate = (gateId: string, targetId: string) => {
    if (isSatisfied(gateId)) {
      usedEdgeIds.add(`${gateId}-${targetId}`);
    }

    const inputs = inputsByTarget.get(gateId) ?? [];
    let met = 0;

    inputs.forEach((input) => {
      if (isSatisfied(input)) {
        met += 1;
        usedEdgeIds.add(`${input}-${gateId}`);
      }
      if (gates.has(input)) {
        visitGate(input, gateId);
      } else {
        conditionInputIds.add(input);
      }
    });

    conditions.set(gateId, { met, satisfied: isSatisfied(gateId), total: inputs.length });
  };

  (inputsByTarget.get(dagNodeId) ?? [])
    .filter((input) => gates.has(input))
    .forEach((gateId) => visitGate(gateId, dagNodeId));

  const hasAliasInput = [...conditions.keys()].some((gateId) =>
    (inputsByTarget.get(gateId) ?? []).some((input) => nodeTypes.get(input) === "asset-alias"),
  );

  if (hasAliasInput) {
    return undefined;
  }

  const collectWithAncestors = (startIds: Iterable<string>) => {
    const found = new Set<string>();
    const pending = [...startIds];

    for (let nodeId = pending.pop(); nodeId !== undefined; nodeId = pending.pop()) {
      if (nodeId !== dagNodeId && !found.has(nodeId)) {
        found.add(nodeId);
        pending.push(...(inputsByTarget.get(nodeId) ?? []));
      }
    }

    return found;
  };

  const metInputIds = [...conditionInputIds].filter(isSatisfied);
  const fadedEdgeIds = new Set<string>();
  const fadedNodeIds = new Set<string>();

  if (metInputIds.length > 0) {
    const usedNodeIds = collectWithAncestors(metInputIds);
    const upstreamNodeIds = collectWithAncestors(conditionInputIds);

    edges.forEach(({ source_id: sourceId, target_id: targetId }) => {
      const edgeId = `${sourceId}-${targetId}`;
      const isConditionEdge =
        conditions.has(targetId) || (targetId === dagNodeId && conditions.has(sourceId));

      if (!isConditionEdge && !upstreamNodeIds.has(targetId)) {
        return;
      }
      if (usedNodeIds.has(sourceId) && usedNodeIds.has(targetId)) {
        usedEdgeIds.add(edgeId);
      } else if (!usedEdgeIds.has(edgeId)) {
        fadedEdgeIds.add(edgeId);
      }
    });
    upstreamNodeIds.forEach((nodeId) => {
      if (!usedNodeIds.has(nodeId)) {
        fadedNodeIds.add(nodeId);
      }
    });
  }

  return { conditions, fadedEdgeIds, fadedNodeIds, usedEdgeIds };
};
