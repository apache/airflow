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
import type { PropsWithChildren } from "react";

import { Box } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { MdOutlineAccountTree } from "react-icons/md";
import { Navigate, Outlet, useLocation } from "react-router-dom";

import { usePersistentSearchParamKeys } from "src/constants/persistentSearchParams";
import { useGraphAsTab } from "src/hooks/useUserSettings";
import { useGraphTabPath } from "src/utils/tab";

import { NavTabs, type NavTab } from "./NavTabs";

type Props = {
  /** Value exposed to the active tab via ``useOutletContext`` (so tabs can reuse this level's data). */
  readonly outletContext?: unknown;
  readonly tabs: Array<NavTab>;
} & PropsWithChildren;

/**
 * The contents of the details panel for one level of a Dag — its header, tab bar and open tab.
 *
 * Each level renders this from its own route, nested inside the ``DetailsLayout`` route that owns
 * the Grid, so that moving between runs and task instances swaps only the panel. Keeping it on the
 * level's route is also what lets ``NavTabs`` go on addressing its tabs relatively: the tab values
 * resolve against the path of the route that rendered them.
 */
export const DetailsPanel = ({ children, outletContext, tabs }: Props) => {
  const { t: translate } = useTranslation();
  const persistentKeys = usePersistentSearchParamKeys();
  const { search } = useLocation();
  const [graphAsTab] = useGraphAsTab();
  const isGraphTab = useGraphTabPath() !== "";
  const graphTab = {
    icon: <MdOutlineAccountTree />,
    label: translate("settings.graph.title"),
    search: tabs[0]?.search,
    value: "graph",
  };

  return (
    <>
      {children}
      <NavTabs
        persistentKeys={persistentKeys}
        tabs={graphAsTab ? [...tabs.slice(0, 1), graphTab, ...tabs.slice(1)] : tabs}
      />
      {/* DetailsLayout draws the graph, in the space left here for it. Someone who does not show it as a tab,
        but was sent a link to it, sees the level's first tab instead. */}
      {isGraphTab && !graphAsTab ? <Navigate replace to={{ pathname: ".", search }} /> : undefined}
      {isGraphTab ? undefined : (
        <Box flexGrow={1} overflow="auto" pb={3} px={2}>
          <Outlet context={outletContext} />
        </Box>
      )}
    </>
  );
};
