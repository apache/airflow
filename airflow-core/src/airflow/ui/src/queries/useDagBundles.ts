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
import { useQuery } from "@tanstack/react-query";

import { OpenAPI } from "openapi/requests/core/OpenAPI";

import { useAutoRefresh } from "src/utils";

export type DagBundleSummary = {
  readonly name: string;
  readonly active?: boolean | null;
};

type DagBundleCollection = {
  readonly dag_bundles?: Array<DagBundleSummary>;
};

/**
 * Names of the Dag bundles the signed-in user may read, used to populate the Dag list filter.
 */
export const useDagBundles = () => {
  const refetchInterval = useAutoRefresh({});

  return useQuery({
    queryFn: async (): Promise<Array<DagBundleSummary>> => {
      const response = await fetch(`${OpenAPI.BASE}/api/v2/dagBundles?limit=100`);

      if (!response.ok) {
        throw new Error(`Failed to load Dag bundles: HTTP ${response.status}`);
      }

      const data = (await response.json()) as DagBundleCollection;

      return data.dag_bundles ?? [];
    },
    queryKey: ["dagBundles"],
    refetchInterval,
    staleTime: 60_000,
  });
};
