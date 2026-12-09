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
import { useDagRunServiceGetUpstreamAssetEvents, useDagServiceGetDagDetails } from "openapi/queries";
import type { DAGRunResponse, EdgeResponse, NodeResponse } from "openapi/requests/types.gen";

import { evaluateAssetConditions } from "src/components/Graph/evaluateAssetConditions";

import { useNextRunAssetEvents } from "src/queries/useNextRunAssetEvents";

type AssetRef = { id: number; name?: string | null; uri?: string | null };

// The dependency graph names a resolved asset by id and an unresolved Asset.ref by name or uri.
const getAssetNodeIds = ({ id, name, uri }: AssetRef) => [
  `asset:${id}`,
  ...(name === undefined || name === null ? [] : [`asset-name-ref:${name}`]),
  ...(uri === undefined || uri === null ? [] : [`asset-uri-ref:${uri}`]),
];

type Props = {
  readonly dagId: string;
  readonly dagRun: DAGRunResponse | undefined;
  readonly edges: Array<EdgeResponse>;
  readonly nodes: Array<NodeResponse>;
  readonly runId: string;
};

/**
 * Status of the All/Any conditions that schedule this Dag: with a run selected, against the
 * events that run consumed; otherwise against the events queued toward the next run.
 */
export const useAssetConditionStatus = ({ dagId, dagRun, edges, nodes, runId }: Props) => {
  const dagNodeId = `dag:${dagId}`;
  const conditionIds = new Set(
    nodes.filter((node) => node.type === "asset-condition").map((node) => node.id),
  );
  const hasConditions = edges.some(
    (edge) => edge.target_id === dagNodeId && conditionIds.has(edge.source_id),
  );

  // Only an asset-triggered run was started by the condition; other runs consumed nothing.
  const isAssetTriggeredRun = dagRun?.run_type === "asset_triggered";
  const { data: upstreamEvents } = useDagRunServiceGetUpstreamAssetEvents(
    { dagId, dagRunId: runId },
    undefined,
    { enabled: hasConditions && isAssetTriggeredRun },
  );

  const { data: dag } = useDagServiceGetDagDetails({ dagId }, undefined, {
    enabled: hasConditions && !runId,
  });
  // Partitioned Dags queue per partition key, which a single met/total count can't show.
  const isNextRun = hasConditions && !runId && dag?.timetable_partitioned === false;
  const { isLoading, nextRun, pendingEvents } = useNextRunAssetEvents({
    dagId,
    enabled: isNextRun,
    timetablePartitioned: false,
  });

  let metAssets: Array<AssetRef> | undefined;

  if (isAssetTriggeredRun) {
    metAssets = upstreamEvents?.asset_events.map((event) => ({
      id: event.asset_id,
      name: event.name,
      uri: event.uri,
    }));
  } else if (isNextRun && !isLoading && nextRun !== undefined) {
    metAssets = pendingEvents;
  }

  if (!hasConditions || metAssets === undefined) {
    return undefined;
  }

  const metNodeIds = new Set(metAssets.flatMap(getAssetNodeIds));
  const status = evaluateAssetConditions({
    dagNodeId,
    edges,
    isMet: (nodeId) => metNodeIds.has(nodeId),
    nodes,
  });

  if (status === undefined) {
    return undefined;
  }

  const conditionInputIds = new Set(
    edges.filter((edge) => status.conditions.has(edge.target_id)).map((edge) => edge.source_id),
  );
  // Asset node id -> when its event toward the next run arrived.
  const queuedEvents = new Map<string, string>();

  if (isNextRun) {
    pendingEvents.forEach(({ last_update: lastUpdate, ...asset }) => {
      if (typeof lastUpdate !== "string") {
        return;
      }
      getAssetNodeIds(asset)
        .filter((nodeId) => conditionInputIds.has(nodeId))
        .forEach((nodeId) => queuedEvents.set(nodeId, lastUpdate));
    });
  }

  return { ...status, queuedEvents };
};
