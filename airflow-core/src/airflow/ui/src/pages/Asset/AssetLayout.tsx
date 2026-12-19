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

import { Box, Code, HStack, Text } from "@chakra-ui/react";
import { useReactFlow } from "@xyflow/react";
import { useTranslation } from "react-i18next";
import { MdOutlineStorage, MdOutlineViewModule, MdTimeline } from "react-icons/md";
import { Group, Panel, Separator, useDefaultLayout } from "react-resizable-panels";
import { Outlet, useParams } from "react-router-dom";

import { useAssetServiceGetAsset } from "openapi/queries";
import type { AssetResponse } from "openapi/requests/types.gen";

import { ProgressBar } from "src/system-components";

import { NavTabs } from "src/layouts/Details/NavTabs";

import { BreadcrumbRow, CrumbStack, CrumbText } from "src/components/Breadcrumb";

import { GroupsProvider } from "src/context/groups";
import { usePluginTabs } from "src/hooks/usePluginTabs";
import { useAutoRefresh, useDocumentTitle } from "src/utils";

import { AssetGraph } from "./AssetGraph";
import { AssetPanelButtons } from "./AssetPanelButtons";
import { CreateAssetEvent } from "./CreateAssetEvent";
import { Header } from "./Header";

// A resumed watcher stays pending until a triggerer picks its trigger up, a few seconds later.
const hasPendingWatcher = (asset?: AssetResponse) =>
  asset?.watchers.some((watcher) => !watcher.is_paused && watcher.status === "pending") ?? false;

export const AssetLayout = () => {
  const { i18n, t: translate } = useTranslation(["assets", "common"]);
  const { assetId } = useParams();
  const direction = i18n.dir();
  const [dependencyType, setDependencyType] = useState<"data" | "scheduling">("scheduling");

  const refetchInterval = useAutoRefresh({});

  const { data: asset, isLoading } = useAssetServiceGetAsset(
    { assetId: assetId === undefined ? 0 : parseInt(assetId, 10) },
    undefined,
    {
      enabled: Boolean(assetId),
      refetchInterval: (query) => hasPendingWatcher(query.state.data) && refetchInterval,
    },
  );

  useDocumentTitle(asset?.name);

  const { fitView, getZoom } = useReactFlow();

  const { defaultLayout, onLayoutChanged } = useDefaultLayout({ id: `asset-${direction}` });

  const externalTabs = usePluginTabs("asset");

  const tabs = [
    { icon: <MdTimeline />, label: translate("assets:events"), value: "" },
    { icon: <MdOutlineViewModule />, label: translate("common:partition_other"), value: "partitions" },
    {
      icon: <MdOutlineStorage />,
      label: translate("assets:assetStateStore.title"),
      value: "asset-state-store",
    },
    ...externalTabs,
  ];

  return (
    <>
      <HStack justifyContent="space-between" mb={3}>
        <BreadcrumbRow aria-label={translate("common:breadcrumb")} data-testid="asset-breadcrumb">
          <CrumbText shape={{ hasNotch: false, hasPoint: false }}>
            <CrumbStack
              caption={translate("common:asset_one")}
              isCurrent
              value={asset?.name ?? assetId ?? ""}
            />
          </CrumbText>
        </BreadcrumbRow>
        <CreateAssetEvent asset={asset} variant="outline" withText />
      </HStack>
      <ProgressBar size="xs" visibility={isLoading ? "visible" : "hidden"} />
      <Box flex={1} minH={0}>
        <Group
          defaultLayout={defaultLayout}
          dir={direction}
          key={`asset-${direction}`}
          onLayoutChanged={(layout, meta) => {
            onLayoutChanged(layout, meta);
            if (meta.isUserInteraction) {
              const zoom = getZoom();

              void fitView({ maxZoom: zoom, minZoom: zoom });
            }
          }}
          orientation="horizontal"
        >
          <Panel defaultSize={70} id="asset-graph" minSize={6}>
            <Box
              borderColor="bg.muted"
              borderRadius="md"
              borderWidth="2px"
              height="calc(100% - 12px)" // 12px = 3units of padding
              overflow="hidden"
              position="relative"
            >
              <AssetPanelButtons dependencyType={dependencyType} setDependencyType={setDependencyType} />
              <GroupsProvider dagId="~">
                <AssetGraph asset={asset} dependencyType={dependencyType} />
              </GroupsProvider>
            </Box>
          </Panel>
          <Separator className="resize-handle">
            <Box
              _hover={{ bg: "info.solid" }}
              borderRadius="full"
              cursor="col-resize"
              height="calc(100% - 12px)" // 12px = 3units of padding
              mb={3}
              w={1}
            />
          </Separator>
          <Panel defaultSize={30} id="asset-details" minSize={20}>
            <Box
              display="flex"
              flexDirection="column"
              gap={3}
              height="100%"
              minH={0}
              minW={0}
              paddingInlineStart={2} // not 3 because the transparent resize handle is 1 unit wide
            >
              <Header asset={asset} />
              {asset?.extra && Object.keys(asset.extra).length > 0 ? (
                <div>
                  <Text fontWeight="bold" mb={2}>
                    {translate("assets:additional_data")}
                  </Text>
                  <Code
                    background="bg.subtle"
                    borderRadius="md"
                    color="fg.default"
                    display="block"
                    fontSize="sm"
                    p={2}
                    w="full"
                    whiteSpace="pre"
                  >
                    {JSON.stringify(asset.extra, null, 2)}
                  </Code>
                </div>
              ) : null}

              <NavTabs tabs={tabs} />
              <Outlet />
            </Box>
          </Panel>
        </Group>
      </Box>
    </>
  );
};
