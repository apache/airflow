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

import { Skeleton } from "@chakra-ui/react";
import { createListCollection } from "@chakra-ui/react/collection";
import { useTranslation } from "react-i18next";
import { useSearchParams } from "react-router-dom";

import { useGetPools } from "openapi/queries";
import type { PoolResponse } from "openapi/requests/types.gen";

import { Select } from "src/system-components";

import { DataTable } from "src/components/DataTable";
import type { CardDef } from "src/components/DataTable/types";
import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { ErrorAlert } from "src/components/ErrorAlert";
import { SearchBar } from "src/components/SearchBar";

import type { SearchParamsKeysType } from "src/constants/searchParams";
import { SearchParamsKeys } from "src/constants/searchParams";
import { useAdvancedSearch } from "src/hooks/useAdvancedSearch";
import { useAutoRefresh, useDocumentTitle } from "src/utils";

import AddPoolButton from "./AddPoolButton";
import PoolBarCard from "./PoolBarCard";
import { getPoolsRefetchInterval } from "./getPoolsRefetchInterval";

const cardDef = (): CardDef<PoolResponse> => ({
  card: ({ row }) => <PoolBarCard key={row.name} pool={row} />,
  meta: {
    customSkeleton: <Skeleton height="100px" width="100%" />,
  },
});

export const Pools = () => {
  const { t: translate } = useTranslation(["admin", "common"]);

  useDocumentTitle(translate("common:admin.Pools"));

  const poolSortOptions = createListCollection({
    items: [
      { label: translate("pools.sort.asc"), value: "name" },
      { label: translate("pools.sort.desc"), value: "-name" },
    ],
  });
  const [searchParams, setSearchParams] = useSearchParams();
  const { NAME_PATTERN, OFFSET }: SearchParamsKeysType = SearchParamsKeys;
  const [poolNamePattern, setPoolNamePattern] = useState(searchParams.get(NAME_PATTERN) ?? undefined);
  const advancedSearch = useAdvancedSearch("pools");

  const { setTableURLState, tableURLState } = useTableURLState();
  const { pagination, sorting } = tableURLState;
  const [sort] = sorting;
  const orderBy = sort ? [`${sort.desc ? "-" : ""}${sort.id}`] : ["name"];

  const refetchInterval = useAutoRefresh({});

  const { data, error, isLoading } = useGetPools(
    {
      query: {
        limit: pagination.pageSize,
        offset: pagination.pageIndex * pagination.pageSize,
        order_by: orderBy,
        ...(advancedSearch.enabled
          ? { pool_name_pattern: poolNamePattern ?? undefined }
          : { pool_name_prefix_pattern: poolNamePattern ?? undefined }),
      },
    },
    undefined,
    { refetchInterval: (query) => getPoolsRefetchInterval(query.state.data?.pools, refetchInterval) },
  );

  const handleSearchChange = (value: string) => {
    if (value) {
      searchParams.set(NAME_PATTERN, value);
    } else {
      searchParams.delete(NAME_PATTERN);
    }
    searchParams.delete(OFFSET);
    setSearchParams(searchParams);
    setPoolNamePattern(value);
  };

  const handleSortChange = (details: { value: Array<string> }) => {
    const [firstValue] = details.value;

    if (firstValue !== undefined && firstValue !== "") {
      setTableURLState({
        ...tableURLState,
        sorting: [{ desc: firstValue.startsWith("-"), id: firstValue.replace("-", "") }],
      });
    }
  };

  return (
    <>
      <ErrorAlert error={error} />
      <DataTable
        cardDef={cardDef()}
        columns={[]}
        data={data ? data.pools : []}
        displayMode="card"
        filterActions={
          <SearchBar
            advancedSearch={advancedSearch}
            defaultValue={poolNamePattern ?? ""}
            onChange={handleSearchChange}
            placeholder={translate("pools.searchPlaceholder")}
          />
        }
        initialState={tableURLState}
        isLoading={isLoading}
        modelName="admin:pools.pool"
        noRowsMessage={translate("pools.noPoolsFound")}
        onStateChange={setTableURLState}
        prefixSearch={Boolean(poolNamePattern) && !advancedSearch.enabled}
        presentationActions={
          <Select.Root
            borderWidth={0}
            collection={poolSortOptions}
            defaultValue={["name"]}
            onValueChange={handleSortChange}
            width={130}
          >
            <Select.Trigger>
              <Select.ValueText placeholder={translate("pools.sort.placeholder")} />
            </Select.Trigger>

            <Select.Content>
              {poolSortOptions.items.map((option) => (
                <Select.Item item={option} key={option.value}>
                  {option.label}
                </Select.Item>
              ))}
            </Select.Content>
          </Select.Root>
        }
        primaryActions={<AddPoolButton />}
        total={data ? data.total_entries : 0}
      />
    </>
  );
};
