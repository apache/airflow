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
import { useParams } from "react-router-dom";

import { DagVersionSelect } from "src/components/DagVersionSelect";
import { GraphTaskFilters } from "src/components/GraphTaskFilters";

import { GroupsContext, useGroups } from "src/context/groups";

import { Graph } from "./Graph";
import { GraphOptions, OptionsPopover } from "./PanelButtons";

/**
 * The Graph and its controls, next to the Grid. They share which groups are open, but not:
 *
 * - All group ids: the Graph reports only those its filters leave, and the Grid expands every one of them.
 * - The page of a mapped task: the Grid pages through the map indexes of all its runs and the Graph through
 *   those of one, so the one with fewer would keep pulling the other back. The Graph follows the Grid's page
 *   until it is paged itself, and again once something else is selected.
 */
export const GraphTab = () => {
  const groups = useGroups();
  const selection = JSON.stringify(useParams());
  const [paged, setPaged] = useState<{ pages: Record<string, number>; selection: string }>();
  const ownPages = paged?.selection === selection ? paged.pages : {};

  return (
    <Box flex={1} mb={3} minH={0} position="relative">
      <Flex gap={1} insetInlineEnd={2} position="absolute" top={2} zIndex={1}>
        <GraphTaskFilters />
        <OptionsPopover>
          <DagVersionSelect />
          <GraphOptions />
        </OptionsPopover>
      </Flex>
      <GroupsContext.Provider
        value={{
          ...groups,
          mappedPages: { ...groups.mappedPages, ...ownPages },
          setAllGroupIds: () => undefined,
          setMappedPage: (taskId, page) => setPaged({ pages: { ...ownPages, [taskId]: page }, selection }),
        }}
      >
        <Graph />
      </GroupsContext.Provider>
    </Box>
  );
};
