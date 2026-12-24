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
import { type InfiniteData, useInfiniteQuery, type UseInfiniteQueryOptions } from "@tanstack/react-query";

import { UseGetDagTagsKeyFn } from "openapi/queries";
import { getDagTags } from "openapi/requests/sdk.gen";
import type { DagTagCollectionResponse } from "openapi/requests/types.gen";

export const useDagTagsInfinite = <TError = unknown>(
  {
    advancedSearch = false,
    limit,
    orderBy,
    tagNamePattern,
  }: {
    advancedSearch?: boolean;
    limit?: number;
    orderBy?: Array<string>;
    tagNamePattern?: string;
  } = {},
  queryKey?: Array<unknown>,
  options?: Omit<
    UseInfiniteQueryOptions<
      DagTagCollectionResponse,
      TError,
      InfiniteData<DagTagCollectionResponse>,
      Array<unknown>,
      number
    >,
    "queryFn" | "queryKey"
  >,
) =>
  useInfiniteQuery({
    getNextPageParam: (
      lastPage: DagTagCollectionResponse,
      _allPages: Array<DagTagCollectionResponse>,
      lastPageParam: number,
    ) => (lastPageParam < lastPage.total_entries ? lastPage.tags.length + lastPageParam : undefined),
    getPreviousPageParam: (
      firstPage: DagTagCollectionResponse,
      _allPages: Array<DagTagCollectionResponse>,
      firstPageParam: number,
    ) => (firstPageParam > 0 ? -firstPage.tags.length + firstPageParam : undefined),
    initialPageParam: 0,
    queryFn: ({ pageParam, signal }: { pageParam: number; signal: AbortSignal }) =>
      getDagTags({
        query: {
          limit,
          offset: pageParam,
          order_by: orderBy,
          ...(advancedSearch
            ? { tag_name_pattern: tagNamePattern }
            : { tag_name_prefix_pattern: tagNamePattern }),
        },
        signal,
        throwOnError: true,
      }).then((res) => res.data),
    queryKey: UseGetDagTagsKeyFn(
      {
        query: {
          limit,
          order_by: orderBy,
          ...(advancedSearch
            ? { tag_name_pattern: tagNamePattern }
            : { tag_name_prefix_pattern: tagNamePattern }),
        },
      },
      queryKey,
    ),
    ...options,
  });
