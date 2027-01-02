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

import { Box, Flex } from "@chakra-ui/react";
import { useLocation } from "react-router-dom";

import { DagVersionSelect } from "src/components/DagVersionSelect";
import { GraphTaskFilters } from "src/components/GraphTaskFilters";

import { GroupsContext, type GroupsContextType, useGroups } from "src/context/groups";

import { Graph } from "./Graph";
import { GraphOptions, OptionsPopover } from "./PanelButtons";

const useGraphGroups = (): GroupsContextType => {
  const groups = useGroups();
  const { pathname } = useLocation();
  // The Grid next to it pages through the map indexes of all its runs, the Graph through those of one. If they
  // shared a page, the Graph would keep moving the Grid back to the last page of that run.
  const [paged, setPaged] = useState<{ pages: Record<string, number>; pathname: string }>();
  const ownPages = paged?.pathname === pathname ? paged.pages : {};

  return {
    ...groups,
    mappedPages: { ...groups.mappedPages, ...ownPages },
    // The Graph reports only the groups its filters leave, and the Grid can expand all of them.
    setAllGroupIds: () => undefined,
    setMappedPage: (taskId, page) => setPaged({ pages: { ...ownPages, [taskId]: page }, pathname }),
  };
};

export const GraphTab = () => {
  const graphGroups = useGraphGroups();

  return (
    <Box flex={1} mb={3} minH={0} position="relative">
      <Flex gap={1} insetInlineEnd={2} position="absolute" top={2} zIndex={1}>
        <GraphTaskFilters />
        <OptionsPopover>
          <DagVersionSelect />
          <GraphOptions />
        </OptionsPopover>
      </Flex>
      <GroupsContext.Provider value={graphGroups}>
        <Graph />
      </GroupsContext.Provider>
    </Box>
  );
};
