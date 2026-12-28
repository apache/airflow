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
import { useLocalStorage } from "usehooks-ts";

import type { AssetResponse } from "openapi/requests/types.gen";

import { AssetDependencyGraph } from "src/components/Graph/AssetDependencyGraph";
import type { Direction } from "src/components/Graph/DirectionDropdown";

import { directionKey } from "src/constants/localStorage";
import { useDefaultGraphDirection } from "src/hooks/useUserSettings";
import { useDependencyGraph } from "src/queries/useDependencyGraph";

export const AssetGraph = ({
  asset,
  dependencyType = "scheduling",
}: {
  readonly asset?: AssetResponse;
  readonly dependencyType?: "data" | "scheduling";
}) => {
  const { assetId } = useParams();

  // Fetch graph data from backend - filtering is done server-side
  const { data: graphData = { edges: [], nodes: [] } } = useDependencyGraph(`asset:${assetId}`, {
    dependencyType,
  });

  const [defaultDirection] = useDefaultGraphDirection();
  const [direction] = useLocalStorage<Direction>(directionKey(assetId ?? ""), defaultDirection);

  const selectedNodeIds = assetId === undefined ? [] : [`asset:${assetId}`];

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
