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
import { useDependenciesServiceGetAssetGroupDependencies } from "openapi/queries";

import { AssetDependencyGraph } from "src/components/Graph/AssetDependencyGraph";

import { useDefaultGraphDirection } from "src/hooks/useUserSettings";

type AssetGroupGraphProps = {
  readonly groupName: string;
};

export const AssetGroupGraph = ({ groupName }: AssetGroupGraphProps) => {
  const { data: graphData, error: graphError } = useDependenciesServiceGetAssetGroupDependencies({
    group: groupName,
  });

  const [direction] = useDefaultGraphDirection();

  return (
    <AssetDependencyGraph
      direction={direction}
      downloadName={groupName || "asset-group"}
      error={graphError}
      graphData={graphData}
      selectedNodeIds={graphData?.asset_node_ids ?? []}
    />
  );
};
