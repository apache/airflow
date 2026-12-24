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
import { useState } from "react";

import { Box } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { useParams, useSearchParams } from "react-router-dom";

import { useGetAssetEvents, useGetMappedTaskInstance } from "openapi/queries";

import { AssetEvents as AssetEventsTable } from "src/components/Assets/AssetEvents";
import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { SearchBar } from "src/components/SearchBar";

import { SearchParamsKeys, type SearchParamsKeysType } from "src/constants/searchParams";
import { useAdvancedSearch } from "src/hooks/useAdvancedSearch";
import { getRegionQueryParams, useTaskInstanceCoordinates } from "src/hooks/useTaskInstanceCoordinates";
import { isStatePending, useAutoRefresh } from "src/utils";

export const AssetEvents = () => {
  const { dagId = "", mapIndex = "-1", runId = "", taskId = "" } = useParams();
  const coordinates = useTaskInstanceCoordinates();
  const regional = coordinates.regionId !== undefined;
  const { NAME_PATTERN, OFFSET }: SearchParamsKeysType = SearchParamsKeys;
  const [searchParams, setSearchParams] = useSearchParams();
  const { t: translate } = useTranslation(["assets"]);

  const [assetNameSearch, setAssetNameSearch] = useState(searchParams.get(NAME_PATTERN) ?? "");
  const advancedSearch = useAdvancedSearch("asset-events");

  const parsedMapIndex = parseInt(mapIndex, 10);

  const regionQuery = getRegionQueryParams(coordinates);
  const { data: taskInstance } = useGetMappedTaskInstance(
    {
      path: {
        dag_id: dagId,
        dag_run_id: runId,
        map_index: parsedMapIndex,
        task_id: taskId,
      },
      ...(regionQuery === undefined ? {} : { query: regionQuery }),
    },
    undefined,
    {
      enabled: !isNaN(parsedMapIndex),
    },
  );

  const refetchInterval = useAutoRefresh({ dagId });

  const { setTableURLState, tableURLState } = useTableURLState();
  const { pagination, sorting } = tableURLState;

  const handleSearchChange = (value: string) => {
    setAssetNameSearch(value);
    // Reset pagination when searching
    setTableURLState({
      ...tableURLState,
      pagination: { ...pagination, pageIndex: 0 },
    });
    if (value) {
      searchParams.set(NAME_PATTERN, value);
    } else {
      searchParams.delete(NAME_PATTERN);
    }
    searchParams.delete(OFFSET);
    setSearchParams(searchParams);
  };

  const handleOrderByChange = (order: string) => {
    setTableURLState({
      ...tableURLState,
      sorting: [{ desc: order.startsWith("-"), id: order.startsWith("-") ? order.slice(1) : order }],
    });
  };

  const orderBy =
    sorting.length > 0 && sorting[0] ? [`${sorting[0].desc ? "-" : ""}${sorting[0].id}`] : ["-timestamp"];

  const { data: assetEventsData, isLoading } = useGetAssetEvents(
    {
      query: {
        limit: pagination.pageSize,
        ...(advancedSearch.enabled
          ? { name_pattern: assetNameSearch || undefined }
          : { name_prefix_pattern: assetNameSearch || undefined }),
        offset: pagination.pageIndex * pagination.pageSize,
        order_by: orderBy,
        source_dag_id: dagId,
        source_map_index: regional ? undefined : parseInt(mapIndex, 10),
        source_run_id: runId,
        source_task_id: taskId,
        source_task_instance_id: regional ? taskInstance?.id : undefined,
      },
    },
    undefined,
    {
      enabled: !regional || taskInstance !== undefined,
      refetchInterval: () => isStatePending(taskInstance?.state) && refetchInterval,
    },
  );

  return (
    <Box>
      <Box maxWidth="500px" mb={4}>
        <SearchBar
          advancedSearch={advancedSearch}
          defaultValue={assetNameSearch}
          hotkeyDisabled
          onChange={handleSearchChange}
          placeholder={translate("searchPlaceholder")}
        />
      </Box>
      <AssetEventsTable
        data={assetEventsData}
        isLoading={isLoading}
        prefixSearch={assetNameSearch !== "" && !advancedSearch.enabled}
        setOrderBy={handleOrderByChange}
        setTableUrlState={setTableURLState}
        tableUrlState={tableURLState}
        titleKey="common:createdAssetEvent"
      />
    </Box>
  );
};
