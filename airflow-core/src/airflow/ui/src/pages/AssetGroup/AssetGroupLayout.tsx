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
import { Box, HStack, Text } from "@chakra-ui/react";
import type { ColumnDef } from "@tanstack/react-table";
import { useReactFlow } from "@xyflow/react";
import type { TFunction } from "i18next";
import { useTranslation } from "react-i18next";
import { FiDatabase } from "react-icons/fi";
import { Group, Panel, Separator, useDefaultLayout } from "react-resizable-panels";
import { useLocation, useParams } from "react-router-dom";

import { useAssetServiceGetAssetsUi } from "openapi/queries";
import type { AssetResponse } from "openapi/requests/types.gen";

import { ProgressBar, RouterLink } from "src/system-components";

import { CreateAssetEvent } from "src/pages/Asset/CreateAssetEvent";

import { BreadcrumbRow, CrumbLink, CrumbStack, CrumbText } from "src/components/Breadcrumb";
import { DataTable } from "src/components/DataTable";
import type { DataTableFeatures } from "src/components/DataTable/features";
import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { ErrorAlert } from "src/components/ErrorAlert";
import { HeaderCard } from "src/components/HeaderCard";
import Time from "src/components/Time";

import { GroupsProvider } from "src/context/groups";
import { useDocumentTitle } from "src/utils";
import { decodeAssetGroupFromPathname } from "src/utils/assetGroup";

import { AssetGroupGraph } from "./AssetGroupGraph";

type AssetRow = { row: { original: AssetResponse } };

const createColumns = (translate: TFunction): Array<ColumnDef<DataTableFeatures, AssetResponse>> => [
  {
    accessorKey: "name",
    cell: ({ row: { original } }: AssetRow) => (
      <RouterLink fontWeight="bold" to={`/assets/${original.id}`}>
        {original.name}
      </RouterLink>
    ),
    enableHiding: false,
    header: () => translate("name"),
  },
  {
    accessorKey: "uri",
    cell: ({ row: { original } }: AssetRow) => <Text overflowWrap="anywhere">{original.uri}</Text>,
    header: () => translate("uri"),
  },
  {
    accessorKey: "last_asset_event_timestamp",
    cell: ({ row: { original } }: AssetRow) => {
      const timestamp = original.last_asset_event?.timestamp;

      return timestamp === null || timestamp === undefined ? undefined : <Time datetime={timestamp} />;
    },
    header: () => translate("lastAssetEvent"),
  },
  {
    accessorKey: "trigger",
    cell: ({ row }) => <CreateAssetEvent asset={row.original} />,
    enableHiding: false,
    enableSorting: false,
    header: "",
  },
];

export const AssetGroupLayout = () => {
  const { i18n, t: translate } = useTranslation(["assets", "common"]);
  const { pathname } = useLocation();
  const { groupName: rawGroupName } = useParams();
  const groupName = decodeAssetGroupFromPathname(pathname, rawGroupName);
  const displayGroupName = groupName === "" ? translate("emptyGroup") : (groupName ?? "");
  const direction = i18n.dir();

  useDocumentTitle(displayGroupName);

  const { setTableURLState, tableURLState } = useTableURLState();
  const { pagination, sorting } = tableURLState;
  const [sort] = sorting;
  const orderBy = sort ? [`${sort.desc ? "-" : ""}${sort.id}`] : ["-last_asset_event_timestamp"];

  const { data, error, isLoading } = useAssetServiceGetAssetsUi(
    {
      group: groupName,
      limit: pagination.pageSize,
      offset: pagination.pageIndex * pagination.pageSize,
      orderBy,
    },
    undefined,
    {
      enabled: groupName !== undefined,
      placeholderData: (prev) => prev,
    },
  );

  const assets = data?.assets ?? [];
  const totalEntries = data?.total_entries ?? 0;

  const { fitView, getZoom } = useReactFlow();
  const { defaultLayout, onLayoutChanged } = useDefaultLayout({ id: `asset-group-${direction}` });

  const columns = createColumns(translate);

  const stats = [{ label: translate("common:asset_other"), value: totalEntries }];

  return (
    <>
      <HStack justifyContent="space-between" mb={3}>
        <BreadcrumbRow aria-label={translate("common:breadcrumb")} data-testid="asset-group-breadcrumb">
          <CrumbLink shape={{ hasNotch: false, hasPoint: true }} to="/assets/groups">
            <CrumbStack
              caption={translate("common:nav.assets")}
              value={translate("common:assetGroup_other")}
            />
          </CrumbLink>
          <CrumbText shape={{ hasNotch: true, hasPoint: false }}>
            <CrumbStack caption={translate("common:assetGroup_one")} isCurrent value={displayGroupName} />
          </CrumbText>
        </BreadcrumbRow>
      </HStack>
      <ProgressBar size="xs" visibility={isLoading ? "visible" : "hidden"} />
      <Box flex={1} minH={0}>
        <Group
          defaultLayout={defaultLayout}
          dir={direction}
          key={`asset-group-${direction}`}
          onLayoutChanged={(layout, meta) => {
            onLayoutChanged(layout, meta);
            if (meta.isUserInteraction) {
              const zoom = getZoom();

              void fitView({ maxZoom: zoom, minZoom: zoom });
            }
          }}
          orientation="horizontal"
        >
          <Panel defaultSize={65} id="asset-group-graph" minSize={6}>
            <Box
              borderColor="bg.muted"
              borderRadius="md"
              borderWidth="2px"
              height="calc(100% - 12px)"
              overflow="hidden"
              position="relative"
            >
              <GroupsProvider dagId="~">
                {groupName === undefined ? undefined : <AssetGroupGraph groupName={groupName} />}
              </GroupsProvider>
            </Box>
          </Panel>
          <Separator className="resize-handle">
            <Box
              _hover={{ bg: "info.solid" }}
              borderRadius="full"
              cursor="col-resize"
              height="calc(100% - 12px)"
              mb={3}
              w={1}
            />
          </Separator>
          <Panel defaultSize={35} id="asset-group-details" minSize={20}>
            <Box
              display="flex"
              flexDirection="column"
              gap={3}
              height="100%"
              minH={0}
              minW={0}
              overflow="auto"
              paddingInlineStart={2}
            >
              <HeaderCard icon={<FiDatabase />} stats={stats} title={displayGroupName} type="assetGroup" />
              <DataTable
                columns={columns}
                columnVisibilityKey="assetGroup:assets"
                data={assets}
                errorMessage={<ErrorAlert error={error} />}
                initialState={tableURLState}
                isLoading={isLoading}
                modelName="common:asset"
                onStateChange={setTableURLState}
                total={totalEntries}
              />
            </Box>
          </Panel>
        </Group>
      </Box>
    </>
  );
};
