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
import { useEffect } from "react";

import { MAPPED_PAGE_SIZE } from "src/layouts/Details/Grid/constants";

import { useGroups } from "src/context/groups";
import type { MappedPageResult } from "src/queries/useMappedTaskInstances";

/** Which mapped tasks are expanded (shared with task groups) and the page of map indexes each one shows. */
export const useMappedExpansion = () => {
  const { mappedPages, mappedTaskIds, openGroupIds, setMappedPage, toggleGroupId } = useGroups();

  return {
    expandedTaskIds: mappedTaskIds.filter((id) => openGroupIds.includes(id)),
    getPage: (taskId: string) => mappedPages[taskId] ?? 0,
    setPage: setMappedPage,
    toggle: toggleGroupId,
  };
};

/**
 * Moves a mapped task back to its last page when it is past it, as after switching to a run with
 * fewer map indexes. Waits until every run asked about has answered for the task, or for every task
 * of the group whose page it is.
 */
export const useClampMappedPages = (results: Array<MappedPageResult>) => {
  const { getPage, setPage } = useMappedExpansion();

  useEffect(() => {
    const totals = new Map<string, number | undefined>();

    for (const { data, isPlaceholderData, pageKey, taskId } of results) {
      // The tasks of a mapped task group share the group's page.
      const key = pageKey ?? taskId;
      const total = data === undefined || isPlaceholderData ? undefined : (data.total_entries ?? undefined);
      const known = totals.has(key) ? totals.get(key) : 0;

      totals.set(key, known === undefined || total === undefined ? undefined : Math.max(known, total));
    }
    for (const [taskId, total] of totals) {
      const lastPage = total === undefined ? undefined : Math.max(0, Math.ceil(total / MAPPED_PAGE_SIZE) - 1);

      if (lastPage !== undefined && getPage(taskId) > lastPage) {
        setPage(taskId, lastPage);
      }
    }
  });
};
