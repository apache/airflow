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
import type { ColumnDef } from "@tanstack/react-table";
import type { TFunction } from "i18next";
import { useTranslation } from "react-i18next";
import { useSearchParams } from "react-router-dom";

import { useAssetServiceGetAssetGroupsUi } from "openapi/queries";
import type { AssetGroupResponse } from "openapi/requests/types.gen";

import { RouterLink } from "src/system-components";

import { AssetsLayout } from "src/layouts/AssetsLayout";

import { DataTable } from "src/components/DataTable";
import type { DataTableFeatures } from "src/components/DataTable/features";
import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { ErrorAlert } from "src/components/ErrorAlert";
import { SearchBar } from "src/components/SearchBar";
import Time from "src/components/Time";

import { SearchParamsKeys, type SearchParamsKeysType } from "src/constants/searchParams";
import { useAdvancedSearch } from "src/hooks/useAdvancedSearch";
import { useDocumentTitle } from "src/utils";
import { getAssetGroupPath } from "src/utils/assetGroup";

type AssetGroupRow = { row: { original: AssetGroupResponse } };

const createColumns = (translate: TFunction): Array<ColumnDef<DataTableFeatures, AssetGroupResponse>> => [
  {
    accessorKey: "group",
    cell: ({ row: { original } }: AssetGroupRow) => (
      <RouterLink fontWeight="bold" to={getAssetGroupPath(original.group)}>
        {original.group === "" ? translate("emptyGroup") : original.group}
      </RouterLink>
    ),
    header: () => translate("group"),
  },
  {
    accessorKey: "asset_count",
    header: () => translate("assetCount"),
  },
  {
    accessorKey: "last_asset_event_timestamp",
    cell: ({ row: { original } }: AssetGroupRow) => {
      const timestamp = original.last_asset_event_timestamp;

      return timestamp === null || timestamp === undefined ? undefined : <Time datetime={timestamp} />;
    },
    header: () => translate("lastAssetEvent"),
  },
];

const { GROUP_PATTERN, LIMIT, OFFSET }: SearchParamsKeysType = SearchParamsKeys;

export const AssetGroupsList = () => {
  const { t: translate } = useTranslation(["assets", "common"]);

  useDocumentTitle(translate("common:assetGroup_other"));

  const [searchParams, setSearchParams] = useSearchParams();

  const groupPattern = searchParams.get(GROUP_PATTERN) ?? "";
  const advancedSearch = useAdvancedSearch("asset_groups", { resetOffset: groupPattern !== "" });

  const { setTableURLState, tableURLState } = useTableURLState();
  const { pagination, sorting } = tableURLState;
  const [sort] = sorting;
  const orderBy = sort ? `${sort.desc ? "-" : ""}${sort.id}` : "-last_asset_event_timestamp";

  const { data, error, isLoading } = useAssetServiceGetAssetGroupsUi(
    {
      ...(advancedSearch.enabled
        ? { groupPattern: groupPattern || undefined }
        : { groupPrefixPattern: groupPattern || undefined }),
      limit: pagination.pageSize,
      offset: pagination.pageIndex * pagination.pageSize,
      orderBy,
    },
    undefined,
    { placeholderData: (prev) => prev },
  );

  const columns = createColumns(translate);
  const totalEntries = data?.total_entries ?? 0;

  const handleSearchChange = (value: string) => {
    const next = new URLSearchParams(searchParams);

    if (value) {
      next.set(GROUP_PATTERN, value);
    } else {
      next.delete(GROUP_PATTERN);
    }
    if (next.has(LIMIT)) {
      next.set(OFFSET, "0");
    } else {
      next.delete(OFFSET);
    }
    setSearchParams(next);
  };

  return (
    <AssetsLayout>
      <DataTable
        columns={columns}
        data={data?.asset_groups ?? []}
        errorMessage={<ErrorAlert error={error} />}
        filterActions={
          <SearchBar
            advancedSearch={advancedSearch}
            defaultValue={groupPattern}
            onChange={handleSearchChange}
            placeholder={translate("searchGroupsPlaceholder")}
          />
        }
        initialState={tableURLState}
        isLoading={isLoading}
        modelName="common:assetGroup"
        onStateChange={setTableURLState}
        prefixSearch={groupPattern !== "" && !advancedSearch.enabled}
        total={totalEntries}
      />
    </AssetsLayout>
  );
};
