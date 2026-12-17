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

import { Flex } from "@chakra-ui/react";
import type { ColumnDef } from "@tanstack/react-table";
import type { TFunction } from "i18next";
import { useTranslation } from "react-i18next";
import { useSearchParams } from "react-router-dom";

import { useConnectionServiceGetConnections } from "openapi/queries";
import type { ConnectionResponse } from "openapi/requests/types.gen";

import { Tooltip, ActionBar } from "src/system-components";

import { DataTable } from "src/components/DataTable";
import {
  SelectionHeaderCheckbox,
  SelectionProvider,
  SelectionRowCheckbox,
} from "src/components/DataTable/RowSelection";
import type { DataTableFeatures } from "src/components/DataTable/features";
import { useRowSelection, type GetColumnsParams } from "src/components/DataTable/useRowSelection";
import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { ErrorAlert } from "src/components/ErrorAlert";
import { SearchBar } from "src/components/SearchBar";
import { TeamName } from "src/components/TeamName";
import Time from "src/components/Time";

import { SearchParamsKeys, type SearchParamsKeysType } from "src/constants/searchParams";
import { useAdvancedSearch } from "src/hooks/useAdvancedSearch";
import { useConfig } from "src/queries/useConfig.tsx";
import { useConnectionTypeMeta } from "src/queries/useConnectionTypeMeta";
import { formatNumber, useDocumentTitle } from "src/utils";

import AddConnectionButton from "./AddConnectionButton";
import DeleteConnectionButton from "./DeleteConnectionButton";
import DeleteConnectionsButton from "./DeleteConnectionsButton";
import DuplicateConnectionButton from "./DuplicateConnectionButton";
import EditConnectionButton from "./EditConnectionButton";
import { NothingFoundInfo } from "./NothingFoundInfo";
import TestConnectionButton from "./TestConnectionButton";

export type ConnectionBody = {
  conn_type: string;
  connection_id: string;
  description: string;
  extra: string;
  host: string;
  login: string;
  password: string;
  port: string;
  schema: string;
  team_name: string;
};

const getColumns = ({
  hasSelection,
  multiTeam,
  translate,
}: {
  hasSelection: boolean;
  translate: TFunction;
} & GetColumnsParams): Array<ColumnDef<DataTableFeatures, ConnectionResponse>> => {
  const columns: Array<ColumnDef<DataTableFeatures, ConnectionResponse>> = [
    {
      accessorKey: "select",
      cell: ({ row }) => <SelectionRowCheckbox rowKey={row.original.connection_id} />,
      enableHiding: false,
      enableSorting: false,
      header: () => <SelectionHeaderCheckbox />,
      meta: {
        skeletonWidth: 10,
      },
    },
    {
      accessorKey: "connection_id",
      header: translate("connections.columns.connectionId"),
    },
    {
      accessorKey: "conn_type",
      header: translate("connections.columns.connectionType"),
    },
    {
      accessorKey: "description",
      header: translate("columns.description"),
    },
    {
      accessorKey: "host",
      header: translate("connections.columns.host"),
    },
    {
      accessorKey: "port",
      header: translate("connections.columns.port"),
    },
    {
      accessorKey: "updated_at",
      cell: ({ row: { original } }) => <Time datetime={original.updated_at} />,
      header: translate("columns.updatedAt"),
    },
    {
      accessorKey: "used_at",
      cell: ({ row: { original } }) => <Time datetime={original.used_at} />,
      header: translate("columns.usedAt"),
    },
    ...(multiTeam
      ? [
          {
            accessorKey: "team_name",
            cell: ({ row: { original } }: { row: { original: ConnectionResponse } }) => (
              <TeamName teamName={original.team_name} />
            ),
            header: translate("columns.team"),
          },
        ]
      : []),
    {
      accessorKey: "actions",
      cell: ({ row: { original } }) => (
        <Flex justifyContent="end">
          <TestConnectionButton connection={original} />
          <EditConnectionButton connection={original} disabled={hasSelection} />
          <DuplicateConnectionButton connection={original} disabled={hasSelection} />
          <DeleteConnectionButton connectionId={original.connection_id} disabled={hasSelection} />
        </Flex>
      ),
      enableHiding: false,
      enableSorting: false,
      header: "",
      meta: {
        skeletonWidth: 10,
      },
    },
  ];

  return columns;
};

export const Connections = () => {
  const { i18n, t: translate } = useTranslation(["admin", "common"]);

  useDocumentTitle(translate("common:admin.Connections"));

  const { setTableURLState, tableURLState } = useTableURLState();
  const [searchParams, setSearchParams] = useSearchParams();
  const { NAME_PATTERN, OFFSET }: SearchParamsKeysType = SearchParamsKeys;
  const [connectionIdPattern, setConnectionIdPattern] = useState(searchParams.get(NAME_PATTERN) ?? undefined);
  const advancedSearch = useAdvancedSearch("connections");
  const multiTeamEnabled = Boolean(useConfig("multi_team"));

  useConnectionTypeMeta(); // Pre-fetch connection type metadata
  const { pagination, sorting } = tableURLState;
  const [sort] = sorting;
  const orderBy = sort ? [`${sort.desc ? "-" : ""}${sort.id}`] : ["connection_id"];
  const { data, error, isLoading } = useConnectionServiceGetConnections({
    ...(advancedSearch.enabled
      ? { connectionIdPattern: connectionIdPattern ?? undefined }
      : { connectionIdPrefixPattern: connectionIdPattern ?? undefined }),
    limit: pagination.pageSize,
    offset: pagination.pageIndex * pagination.pageSize,
    orderBy,
  });

  const { allRowsSelected, clearSelections, handleRowSelect, handleSelectAll, selectedRows } =
    useRowSelection({
      data: data?.connections,
      getKey: (connection) => connection.connection_id,
    });

  const columns = getColumns({
    hasSelection: selectedRows.size > 0,
    multiTeam: multiTeamEnabled,
    translate,
  });

  const handleSearchChange = (value: string) => {
    if (value) {
      searchParams.set(NAME_PATTERN, value);
    } else {
      searchParams.delete(NAME_PATTERN);
    }
    setTableURLState({
      pagination: { ...pagination, pageIndex: 0 },
      sorting,
    });
    searchParams.delete(OFFSET);
    setSearchParams(searchParams);
    setConnectionIdPattern(value);
  };

  return (
    <SelectionProvider
      allRowsSelected={allRowsSelected}
      onRowSelect={handleRowSelect}
      onSelectAll={handleSelectAll}
      selectedRows={selectedRows}
    >
      <DataTable
        columns={columns}
        data={data?.connections ?? []}
        errorMessage={<ErrorAlert error={error} />}
        filterActions={
          <SearchBar
            advancedSearch={advancedSearch}
            defaultValue={connectionIdPattern ?? ""}
            onChange={handleSearchChange}
            placeholder={translate("connections.searchPlaceholder")}
          />
        }
        initialState={tableURLState}
        isLoading={isLoading}
        modelName="admin:connections.connection"
        noRowsMessage={<NothingFoundInfo />}
        onStateChange={setTableURLState}
        prefixSearch={Boolean(connectionIdPattern) && !advancedSearch.enabled}
        primaryActions={<AddConnectionButton />}
        total={data?.total_entries ?? 0}
      />
      <ActionBar.Root closeOnInteractOutside={false} open={Boolean(selectedRows.size)}>
        <ActionBar.Content>
          <ActionBar.SelectionTrigger>
            {formatNumber(selectedRows.size, i18n.language)} {translate("deleteActions.selected")}
          </ActionBar.SelectionTrigger>
          <ActionBar.Separator />
          <Tooltip content={translate("deleteActions.tooltip")}>
            <DeleteConnectionsButton
              clearSelections={clearSelections}
              deleteKeys={[...selectedRows.keys()]}
            />
          </Tooltip>
          <ActionBar.CloseTrigger onClick={clearSelections} />
        </ActionBar.Content>
      </ActionBar.Root>
    </SelectionProvider>
  );
};
