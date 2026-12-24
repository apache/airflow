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
import { useSearchParams } from "react-router-dom";

import { SearchParamsKeys } from "src/constants/searchParams";

/**
 * The coordinate naming the task instance a page shows, as the url carries it. A map index alone does
 * not name a mapped task inside a loop, since every iteration restarts its indexes.
 */
export const useTaskInstanceCoordinates = () => {
  const [searchParams] = useSearchParams();
  const regionIndex = searchParams.get(SearchParamsKeys.REGION_INDEX);

  return {
    regionId: searchParams.get(SearchParamsKeys.REGION_ID) ?? undefined,
    regionIndex: regionIndex === null ? undefined : Number(regionIndex),
  };
};

// Omit `query` entirely when neither region param is set so TanStack Query keys match callers
// (such as route prefetchers) that only pass `path`.
export const getRegionQueryParams = ({
  regionId,
  regionIndex,
}: {
  regionId?: string;
  regionIndex?: number;
}) =>
  regionId === undefined && regionIndex === undefined
    ? undefined
    : { region_id: regionId, region_index: regionIndex };
