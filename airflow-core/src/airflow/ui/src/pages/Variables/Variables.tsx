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

import { Box, Flex, useDisclosure } from "@chakra-ui/react";
import type { ColumnDef } from "@tanstack/react-table";
import type { TFunction } from "i18next";
import { useTranslation } from "react-i18next";
import { useSearchParams } from "react-router-dom";

import { useVariableServiceGetVariables } from "openapi/queries";
import type { VariableResponse } from "openapi/requests/types.gen";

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
import { ExpandCollapseButtons } from "src/components/ExpandCollapseButtons";
import { SearchBar } from "src/components/SearchBar";
import { TeamName } from "src/components/TeamName";
import Time from "src/components/Time";

import { SearchParamsKeys, type SearchParamsKeysType } from "src/constants/searchParams";
import { useAdvancedSearch } from "src/hooks/useAdvancedSearch";
import { useConfig } from "src/queries/useConfig.tsx";
import { formatNumber, useDocumentTitle } from "src/utils";
import { TrimText } from "src/utils/TrimText";

import DeleteVariablesButton from "./DeleteVariablesButton";
import ImportVariablesButton from "./ImportVariablesButton";
import AddVariableButton from "./ManageVariable/AddVariableButton";
import DeleteVariableButton from "./ManageVariable/DeleteVariableButton";
import EditVariableButton from "./ManageVariable/EditVariableButton";

type ColumnProps = {
  readonly open: boolean;
  readonly translate: TFunction;
};

const getColumns = ({
  hasSelection,
  multiTeam,
  open,
  translate,
}: { hasSelection: boolean } & ColumnProps & GetColumnsParams): Array<
  ColumnDef<DataTableFeatures, VariableResponse>
> => {
  const columns: Array<ColumnDef<DataTableFeatures, VariableResponse>> = [
    {
      accessorKey: "select",
      cell: ({ row }) => <SelectionRowCheckbox rowKey={row.original.key} />,
      enableHiding: false,
      enableSorting: false,
      header: () => <SelectionHeaderCheckbox />,
      meta: {
        skeletonWidth: 10,
      },
    },
    {
      accessorKey: "key",
      cell: ({ row }) => <TrimText isClickable onClickContent={row.original} text={row.original.key} />,
      header: translate("columns.key"),
    },
    {
      accessorKey: "value",
      cell: ({ row }) => (
        <Box minWidth={0} overflowWrap="anywhere" wordBreak="break-word">
          <TrimText
            charLimit={open ? (row.original.value?.length ?? 0) : undefined}
            showTooltip
            text={row.original.value ?? null}
          />
        </Box>
      ),
      header: translate("columns.value"),
    },
    {
      accessorKey: "description",
      cell: ({ row }) => (
        <Box minWidth={0} overflowWrap="anywhere" wordBreak="break-word">
          <TrimText
            charLimit={open ? row.original.description?.length : undefined}
            showTooltip
            text={row.original.description}
          />
        </Box>
      ),
      header: translate("columns.description"),
    },
    {
      accessorKey: "is_encrypted",
      header: translate("variables.columns.isEncrypted"),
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
            cell: ({ row: { original } }: { row: { original: VariableResponse } }) => (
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
          <EditVariableButton disabled={hasSelection} variable={original} />
          <DeleteVariableButton deleteKey={original.key} disabled={hasSelection} />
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

export const Variables = () => {
  const { i18n, t: translate } = useTranslation("admin");

  useDocumentTitle(translate("common:admin.Variables"));

  const { setTableURLState, tableURLState } = useTableURLState({
    pagination: { pageIndex: 0, pageSize: 30 },
    sorting: [{ desc: false, id: "key" }],
  }); // To make multiselection smooth
  const [searchParams, setSearchParams] = useSearchParams();
  const { onClose, onOpen, open } = useDisclosure();
  const { NAME_PATTERN, OFFSET }: SearchParamsKeysType = SearchParamsKeys;
  const [variableKeyPattern, setVariableKeyPattern] = useState(searchParams.get(NAME_PATTERN) ?? undefined);
  const advancedSearch = useAdvancedSearch("variables");
  const { pagination, sorting } = tableURLState;
  const [sort] = sorting;
  const orderBy = sort ? [`${sort.desc ? "-" : ""}${sort.id === "value" ? "_val" : sort.id}`] : ["-key"];
  const multiTeamEnabled = Boolean(useConfig("multi_team"));

  const { data, error, isLoading } = useVariableServiceGetVariables({
    limit: pagination.pageSize,
    offset: pagination.pageIndex * pagination.pageSize,
    orderBy,
    ...(advancedSearch.enabled
      ? { variableKeyPattern: variableKeyPattern ?? undefined }
      : { variableKeyPrefixPattern: variableKeyPattern ?? undefined }),
  });

  const { allRowsSelected, clearSelections, handleRowSelect, handleSelectAll, selectedRows } =
    useRowSelection({
      data: data?.variables,
      getKey: (variable) => variable.key,
    });

  const variables = data?.variables ?? [];
  const columns = getColumns({
    hasSelection: selectedRows.size > 0,
    multiTeam: multiTeamEnabled,
    open,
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
    setVariableKeyPattern(value);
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
        data={variables}
        errorMessage={<ErrorAlert error={error} />}
        filterActions={
          <SearchBar
            advancedSearch={advancedSearch}
            defaultValue={variableKeyPattern ?? ""}
            onChange={handleSearchChange}
            placeholder={translate("variables.searchPlaceholder")}
          />
        }
        initialState={tableURLState}
        isLoading={isLoading}
        modelName="admin:variables.variable"
        noRowsMessage={translate("variables.noRowsMessage")}
        onStateChange={setTableURLState}
        prefixSearch={Boolean(variableKeyPattern) && !advancedSearch.enabled}
        presentationActions={
          variables.length > 0 ? (
            <ExpandCollapseButtons
              collapseLabel={translate("common:expand.collapse")}
              expandLabel={translate("common:expand.expand")}
              isExpanded={open}
              onCollapse={onClose}
              onExpand={onOpen}
            />
          ) : undefined
        }
        primaryActions={
          <>
            <ImportVariablesButton disabled={selectedRows.size > 0} />
            <AddVariableButton disabled={selectedRows.size > 0} />
          </>
        }
        total={data?.total_entries ?? 0}
      />
      <ActionBar.Root closeOnInteractOutside={false} open={Boolean(selectedRows.size)}>
        <ActionBar.Content>
          <ActionBar.SelectionTrigger>
            {formatNumber(selectedRows.size, i18n.language)} {translate("deleteActions.selected")}
          </ActionBar.SelectionTrigger>
          <ActionBar.Separator />
          <Tooltip content={translate("variables.delete.tooltip")}>
            <DeleteVariablesButton clearSelections={clearSelections} deleteKeys={[...selectedRows.keys()]} />
          </Tooltip>
          <ActionBar.CloseTrigger onClick={clearSelections} />
        </ActionBar.Content>
      </ActionBar.Root>
    </SelectionProvider>
  );
};
