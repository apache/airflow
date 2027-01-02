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
import { useParams } from "react-router-dom";

import type { AssetResponse } from "openapi/requests/types.gen";

import { AssetDependencyGraph } from "src/components/Graph/AssetDependencyGraph";

import { useGraphDirection } from "src/hooks/useGraphOptions";
import { useDependencyGraph } from "src/queries/useDependencyGraph";
import { getAssetNodeId } from "src/utils/assetGraph";

export const AssetGraph = ({
  asset,
  dependencyType = "scheduling",
}: {
  readonly asset?: AssetResponse;
  readonly dependencyType?: "data" | "scheduling";
}) => {
  const { assetId } = useParams();
  const nodeId = getAssetNodeId(assetId);
  const [direction] = useGraphDirection(nodeId);

  // Fetch graph data from backend - filtering is done server-side
  const { data: graphData = { edges: [], nodes: [] } } = useDependencyGraph(nodeId, {
    dependencyType,
  });

  const selectedNodeIds = assetId === undefined ? [] : [nodeId];

  return (
    <AssetDependencyGraph
      dependencyType={dependencyType}
      direction={direction}
      downloadName={asset?.name ?? asset?.uri ?? "asset"}
      graphData={graphData}
      selectedNodeIds={selectedNodeIds}
    />
  );
};
