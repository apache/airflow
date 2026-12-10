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
import { useEffect, useRef } from "react";

import { MAPPED_PAGE_SIZE } from "src/layouts/Details/Grid/constants";

type Params = {
  /** Task groups enclosing the selected task, which must open for its map index rows to show. */
  ancestorGroupIds: Array<string>;
  mapIndex?: string;
  mappedTaskIds: Array<string>;
  openGroupIds: Array<string>;
  setMappedPage: (taskId: string, page: number) => void;
  setOpenGroupIds: (groupIds: Array<string>) => void;
  taskId?: string;
};

/**
 * Landing on a mapped task instance expands its task, and the groups around it, and pages to the
 * selected map index. It
 * acts once per selected instance, so collapsing or paging away afterwards sticks, and
 * switching Dag runs (same task and map index) leaves the expansion alone.
 */
export const useExpandSelectedMappedTask = ({
  ancestorGroupIds,
  mapIndex,
  mappedTaskIds,
  openGroupIds,
  setMappedPage,
  setOpenGroupIds,
  taskId,
}: Params) => {
  const handledKey = useRef<string | undefined>(undefined);

  useEffect(() => {
    const index = Number(mapIndex);

    if (mapIndex === undefined || taskId === undefined || !Number.isInteger(index) || index < 0) {
      handledKey.current = undefined;

      return;
    }

    const key = `${taskId}/${mapIndex}`;

    if (handledKey.current === key || !mappedTaskIds.includes(taskId)) {
      return;
    }

    handledKey.current = key;
    const toOpen = [...ancestorGroupIds, taskId].filter((id) => !openGroupIds.includes(id));

    if (toOpen.length > 0) {
      setOpenGroupIds([...openGroupIds, ...toOpen]);
    }
    setMappedPage(taskId, Math.floor(index / MAPPED_PAGE_SIZE));
  }, [ancestorGroupIds, mapIndex, mappedTaskIds, openGroupIds, setMappedPage, setOpenGroupIds, taskId]);
};
