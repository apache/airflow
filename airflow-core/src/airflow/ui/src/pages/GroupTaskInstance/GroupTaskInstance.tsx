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
import { MdLoop, MdOutlineTask } from "react-icons/md";
import { useParams } from "react-router-dom";

import { DetailsPanel } from "src/layouts/Details/DetailsPanel";

import { HeaderCardSkeleton } from "src/components/HeaderCardSkeleton";

import { useGridTiSummariesStream } from "src/queries/useGridTISummaries.ts";
import { useIsLoopGroup } from "src/queries/useIsLoopGroup";
import { useDocumentTitle } from "src/utils";

import { TASK_INSTANCE_STAT_SKELETON } from "../TaskInstance/headerSkeleton";
import { Header } from "./Header";

export const GroupTaskInstance = () => {
  const { dagId = "", groupId = "", runId = "" } = useParams();
  const { t: translate } = useTranslation("dag");

  useDocumentTitle(groupId);

  const { summariesByRunId } = useGridTiSummariesStream({ dagId, runIds: runId ? [runId] : [] });
  const gridTISummaries = summariesByRunId.get(runId);
  const taskInstance = gridTISummaries?.task_instances.find((instance) => instance.task_id === groupId);

  const isLoopGroup = useIsLoopGroup(groupId);

  const tabs = [
    { icon: <MdOutlineTask />, label: translate("tabs.taskInstances"), value: "" },
    // Only a looped group has passes to list.
    ...(isLoopGroup ? [{ icon: <MdLoop />, label: translate("loop.iterations"), value: "iterations" }] : []),
  ];

  return (
    <DetailsPanel tabs={tabs}>
      {gridTISummaries === undefined ? (
        <HeaderCardSkeleton stats={TASK_INSTANCE_STAT_SKELETON} type="taskGroup" />
      ) : undefined}
      {taskInstance === undefined ? undefined : <Header taskInstance={taskInstance} />}
    </DetailsPanel>
  );
};
