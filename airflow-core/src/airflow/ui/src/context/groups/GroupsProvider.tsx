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
import { useCallback, useEffect, useRef, useState, type PropsWithChildren } from "react";

import { useParams } from "react-router-dom";
import { useDebouncedCallback } from "use-debounce";
import { useLocalStorage } from "usehooks-ts";

import { useStructureServiceStructureData } from "openapi/queries";

import { findGroupAncestorIds, flattenGraphNodes } from "src/layouts/Details/Grid/utils";

import { allGroupsKey, openGroupsKey } from "src/constants/localStorage";
import useSelectedVersion from "src/hooks/useSelectedVersion";
import { useDefaultTaskGroupsExpanded } from "src/hooks/useUserSettings";

import { GroupsContext, type GroupsContextType } from "./Context";
import { useExpandSelectedMappedTask } from "./useExpandSelectedMappedTask";

type Props = {
  readonly dagId: string;
} & PropsWithChildren;

export const GroupsProvider = ({ children, dagId }: Props) => {
  const [storedOpenGroupIds, setStoredOpenGroupIds, removeStoredOpenGroupIds] =
    useLocalStorage<Array<string> | null>(openGroupsKey(dagId), null);
  const [sessionOpenGroupIds, setSessionOpenGroupIds] = useState<{
    dagId: string;
    groupIds: Array<string>;
  }>();
  const [defaultTaskGroupsExpanded] = useDefaultTaskGroupsExpanded();
  const [allGroupIds, setStoredAllGroupIds, removeStoredAllGroupIds] = useLocalStorage<Array<string>>(
    allGroupsKey(dagId),
    [],
  );

  const allGroupIdsRef = useRef(allGroupIds);

  useEffect(() => {
    allGroupIdsRef.current = allGroupIds;
  }, [allGroupIds]);

  const selectedVersion = useSelectedVersion();

  const { data: structure = { edges: [], nodes: [] } } = useStructureServiceStructureData(
    {
      dagId,
      versionNumber: selectedVersion,
    },
    undefined,
    { enabled: Boolean(dagId) && selectedVersion !== undefined },
  );

  const {
    allGroupIds: observedGroupIds,
    allMappedTaskIds: mappedTaskIds,
    allOperators,
  } = flattenGraphNodes(structure.nodes);
  const savedOpenGroupIds =
    sessionOpenGroupIds?.dagId === dagId ? sessionOpenGroupIds.groupIds : storedOpenGroupIds;
  const defaultOpenGroupIds = defaultTaskGroupsExpanded ? observedGroupIds : [];
  const openGroupIds = savedOpenGroupIds ?? defaultOpenGroupIds;

  const setOpenGroupIds = (groupIds: Array<string>) => {
    setSessionOpenGroupIds({ dagId, groupIds });
    if (
      groupIds.length === defaultOpenGroupIds.length &&
      groupIds.every((id) => defaultOpenGroupIds.includes(id))
    ) {
      removeStoredOpenGroupIds();
    } else {
      setStoredOpenGroupIds(groupIds);
    }
  };

  const setAllGroupIds = useCallback(
    (groupIds: Array<string>) => {
      if (groupIds.length === 0) {
        removeStoredAllGroupIds();
      } else {
        setStoredAllGroupIds(groupIds);
      }
    },
    [removeStoredAllGroupIds, setStoredAllGroupIds],
  );

  useEffect(() => {
    if (JSON.stringify(observedGroupIds) !== JSON.stringify(allGroupIdsRef.current)) {
      setAllGroupIds(observedGroupIds);
    }
  }, [observedGroupIds, setAllGroupIds]);

  const debouncedSetOpenGroupIds = useDebouncedCallback((newGroupIds: Array<string>) => {
    setOpenGroupIds(newGroupIds);
  }, 100);

  const toggleGroupId = (groupId: string) => {
    if (openGroupIds.includes(groupId)) {
      debouncedSetOpenGroupIds(openGroupIds.filter((id) => id !== groupId));
    } else {
      debouncedSetOpenGroupIds([...openGroupIds, groupId]);
    }
  };

  const setOpenGroupIdsImmediate = (newGroupIds: Array<string>) => {
    debouncedSetOpenGroupIds.cancel();
    setOpenGroupIds(newGroupIds);
  };

  const [mappedPages, setMappedPages] = useState<Record<string, number>>({});

  // Pages are keyed by task id, which another Dag can reuse.
  useEffect(() => {
    setMappedPages({});
  }, [dagId]);
  const setMappedPage = useCallback(
    (taskId: string, page: number) => setMappedPages((pages) => ({ ...pages, [taskId]: page })),
    [],
  );

  const { mapIndex, taskId: selectedTaskId } = useParams();

  useExpandSelectedMappedTask({
    ancestorGroupIds:
      selectedTaskId === undefined ? [] : findGroupAncestorIds(structure.nodes, selectedTaskId),
    mapIndex,
    mappedTaskIds,
    openGroupIds,
    setMappedPage,
    setOpenGroupIds: setOpenGroupIdsImmediate,
    taskId: selectedTaskId,
  });

  const value: GroupsContextType = {
    allGroupIds,
    allOperators,
    mappedPages,
    mappedTaskIds,
    openGroupIds,
    setAllGroupIds,
    setMappedPage,
    setOpenGroupIds: setOpenGroupIdsImmediate,
    toggleGroupId,
  };

  return <GroupsContext.Provider value={value}>{children}</GroupsContext.Provider>;
};
