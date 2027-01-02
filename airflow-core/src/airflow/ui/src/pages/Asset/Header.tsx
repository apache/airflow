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
import { useTranslation } from "react-i18next";
import { FiBookOpen, FiDatabase } from "react-icons/fi";

import type { AssetResponse } from "openapi/requests/types.gen";

import { RouterLink } from "src/system-components";

import { AliasesPopover, WatchersPopover } from "src/components/Assets/ListPopover";
import DisplayMarkdownButton from "src/components/DisplayMarkdownButton";
import { HeaderCard } from "src/components/HeaderCard";

import { getAssetGroupPath } from "src/utils/assetGroup";

import { DependencyPopover } from "../AssetsList/DependencyPopover";

export const Header = ({ asset }: { readonly asset?: AssetResponse }) => {
  const { t: translate } = useTranslation("assets");

  const aliases = asset?.aliases ?? [];
  const watchers = asset?.watchers ?? [];

  const stats = [
    {
      label: translate("group"),
      value:
        asset === undefined ? undefined : (
          <RouterLink fontWeight="bold" to={getAssetGroupPath(asset.group)}>
            {asset.group === "" ? translate("emptyGroup") : asset.group}
          </RouterLink>
        ),
    },
    {
      label: translate("producingTasks"),
      value: <DependencyPopover dependencies={asset?.producing_tasks ?? []} type="Task" />,
    },
    {
      label: translate("consumingTasks"),
      value: <DependencyPopover dependencies={asset?.consuming_tasks ?? []} type="Task" />,
    },
    {
      label: translate("scheduledDags"),
      value: <DependencyPopover dependencies={asset?.scheduled_dags ?? []} type="Dag" />,
    },
    // Only assets that actually have them — unlike the dependency stats above, most assets have neither.
    ...(aliases.length ? [{ label: translate("aliases"), value: <AliasesPopover aliases={aliases} /> }] : []),
    ...(watchers.length
      ? [{ label: translate("watchers"), value: <WatchersPopover watchers={watchers} /> }]
      : []),
  ];

  return (
    <HeaderCard
      actions={
        asset?.description ? (
          <DisplayMarkdownButton
            bg="bg"
            header={translate("description")}
            icon={<FiBookOpen />}
            mdContent={asset.description}
            text={translate("description")}
            variant="outline"
          />
        ) : undefined
      }
      icon={<FiDatabase />}
      stats={stats}
      title={asset?.name}
      type="asset"
    />
  );
};
