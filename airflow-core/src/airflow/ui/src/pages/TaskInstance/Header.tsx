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

import { Box, Text } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { MdOutlineTask } from "react-icons/md";

import type {
  IterationProgressResponse,
  TaskInstanceHistoryResponse,
  TaskInstanceResponse,
} from "openapi/requests/types.gen";

import { Tooltip } from "src/system-components";

import { ClearTaskInstanceButton } from "src/components/Clear";
import ClearTaskInstanceDialog from "src/components/Clear/TaskInstance/ClearTaskInstanceDialog";
import { DagVersion } from "src/components/DagVersion";
import { HeaderCard } from "src/components/HeaderCard";
import { LoopDecisionReason } from "src/components/LoopDecisionReason";
import { MarkTaskInstanceAsButton } from "src/components/MarkAs";
import { NotePreview } from "src/components/NotePreview";
import { PluginActions } from "src/components/PluginActions";
import ReactMarkdown from "src/components/ReactMarkdown";
import { SmoothOperatorButton } from "src/components/SmoothOperator/SmoothOperator";
import { TeamName } from "src/components/TeamName";
import Time from "src/components/Time";

import { useHasGridSelection } from "src/context/gridSelection";
import { usePluginActions } from "src/hooks/usePluginActions";
import { useShowTeam } from "src/hooks/useShowTeam";
import { useLoopSummary } from "src/queries/useLoopSummary";
import { useTaskInstanceNote } from "src/queries/useTaskInstanceNote";
import { formatIterationProgress, useDurationFormat } from "src/utils";

import { stateReasonDisplay } from "./stateReason";

/**
 * The card when the task instance itself could not be loaded.
 *
 * Nothing about the instance is in hand, so the identity comes from the URL.
 */
export const HeaderError = ({ error, taskId }: { readonly error?: unknown; readonly taskId: string }) => (
  <HeaderCard error={error} icon={<MdOutlineTask />} stats={[]} title={taskId} type="taskInstance" />
);

export const HistoryHeader = ({
  error,
  taskInstance,
}: {
  readonly error?: unknown;
  readonly taskInstance: TaskInstanceHistoryResponse;
}) => {
  const { t: translate } = useTranslation();

  return (
    <Box display="flex" flexDirection="column" gap={3}>
      <HeaderCard
        error={error}
        errorClosable
        icon={<MdOutlineTask />}
        state={taskInstance.state}
        stats={[
          { label: translate("tryNumber"), value: taskInstance.try_number },
          { label: translate("startDate"), value: <Time datetime={taskInstance.start_date} /> },
          { label: translate("endDate"), value: <Time datetime={taskInstance.end_date} /> },
        ]}
        title={`${taskInstance.task_display_name}${taskInstance.map_index >= 0 ? ` [${taskInstance.map_index}]` : ""}`}
        type="taskInstance"
      />
      <ReactMarkdown>{taskInstance.note ?? ""}</ReactMarkdown>
    </Box>
  );
};

export const Header = ({
  error,
  iterationProgress,
  taskInstance,
}: {
  readonly error?: unknown;
  // How far a running iterated task got, from the Grid's task instance summaries.
  readonly iterationProgress?: IterationProgressResponse | null;
  readonly taskInstance: TaskInstanceResponse;
}) => {
  // The grid's bulk actions replace these while task instances are selected there.
  const hasGridSelection = useHasGridSelection();
  const { i18n, t: translate } = useTranslation();
  const { formatElapsed, renderDuration } = useDurationFormat();
  const pluginActions = usePluginActions("task_instance");
  const { isPending, note, onOpen, onSave, setNote } = useTaskInstanceNote(taskInstance);
  const showTeam = useShowTeam(taskInstance.team_name);
  const loopIteration = taskInstance.loop_iteration;
  const { data: loopSummary } = useLoopSummary({
    dagId: taskInstance.dag_id,
    groupId: loopIteration?.loop_id ?? "",
    runId: taskInstance.dag_run_id,
  });
  const decisionReason = loopSummary?.iterations.find(
    (iteration) => iteration.index === loopIteration?.iteration,
  )?.decision_reason;

  // On the header, not the details tab, so it shows on every tab without duplicating the row.
  const stateReasonDisplayed = stateReasonDisplay(taskInstance.state);
  const stateReason = taskInstance.state_reason;

  const stats = [
    // First, and a stat rather than a banner: it reports why this instance is in the state the
    // header already shows, so it belongs with the rest of that instance's facts.
    ...(stateReasonDisplayed === undefined || stateReason === null || stateReason === undefined
      ? []
      : [
          {
            label: translate(`taskInstance.stateReasonSummary.${stateReasonDisplayed.titleKey}`, {
              totalTries: taskInstance.max_tries + 1,
              // An up_for_retry row is already the next attempt, so the try that failed is the one
              // before it, as next_retry_datetime counts it on the backend.
              tryNumber:
                taskInstance.state === "up_for_retry" ? taskInstance.try_number - 1 : taskInstance.try_number,
            }),
            value: (
              // A reason can run to a whole traceback, so the stat shows its first line and the
              // tooltip carries the rest.
              <Tooltip content={stateReason}>
                <Text data-testid="state-reason-stat" maxW="320px" truncate>
                  {stateReason}
                </Text>
              </Tooltip>
            ),
          },
        ]),
    { label: translate("task.operator"), value: taskInstance.operator_name },
    ...(taskInstance.map_index > -1
      ? [{ label: translate("mapIndex"), value: taskInstance.rendered_map_index }]
      : []),
    ...(taskInstance.try_number > 1
      ? [{ label: translate("tryNumber"), value: taskInstance.try_number }]
      : []),
    ...(loopIteration === null || loopIteration === undefined
      ? []
      : [
          {
            label: translate("common:filters.iteration"),
            value: `${loopIteration.iteration}/${loopSummary?.iterations_ran ?? loopIteration.iteration}`,
          },
        ]),
    ...(decisionReason === undefined
      ? []
      : [
          {
            label: translate("taskInstance.loopDecision"),
            value: <LoopDecisionReason reason={decisionReason} />,
          },
        ]),
    // Only while it runs: once it ended, the state says more than an earlier count.
    ...(iterationProgress === null || iterationProgress === undefined || taskInstance.state !== "running"
      ? []
      : [
          {
            label: translate("taskInstance.iterationProgress"),
            value: formatIterationProgress(iterationProgress, i18n.language),
          },
        ]),
    { label: translate("startDate"), value: <Time datetime={taskInstance.start_date} /> },
    { label: translate("endDate"), value: <Time datetime={taskInstance.end_date} /> },
    ...(taskInstance.start_date
      ? [
          {
            label: translate("duration"),
            value: taskInstance.duration
              ? renderDuration(taskInstance.duration)
              : formatElapsed(taskInstance.start_date, taskInstance.end_date),
          },
        ]
      : []),
    ...(showTeam
      ? [
          {
            label: translate("dagDetails.team"),
            value: <TeamName teamName={taskInstance.team_name} />,
          },
        ]
      : []),
    {
      label: translate("taskInstance.dagVersion"),
      value: <DagVersion version={taskInstance.dag_version} />,
    },
  ];

  // Stable dialog state at header/page level
  const [clearOpen, setClearOpen] = useState(false);

  return (
    <Box display="flex" flexDirection="column" gap={3}>
      <HeaderCard
        actions={
          <>
            {hasGridSelection ? undefined : (
              <>
                <ClearTaskInstanceButton
                  bg="bg"
                  isHotkeyEnabled
                  onOpen={() => setClearOpen(true)}
                  taskInstance={taskInstance}
                  variant="outline"
                />
                <MarkTaskInstanceAsButton
                  bg="bg"
                  isHotkeyEnabled
                  taskInstance={taskInstance}
                  variant="outline"
                />
              </>
            )}
            <PluginActions
              {...pluginActions}
              buttonProps={{ bg: "bg", variant: "outline" }}
              entity={{ destination: "task_instance", taskInstance }}
            />
            <SmoothOperatorButton operatorName={taskInstance.operator_name} taskId={taskInstance.task_id} />
          </>
        }
        error={error}
        errorClosable
        icon={<MdOutlineTask />}
        state={taskInstance.state}
        stats={stats}
        title={`${taskInstance.task_display_name}${taskInstance.map_index > -1 ? ` [${taskInstance.rendered_map_index ?? taskInstance.map_index}]` : ""}`}
        type="taskInstance"
      />
      <NotePreview
        header={translate("note.taskInstance")}
        isPending={isPending}
        note={note}
        onOpen={onOpen}
        onSave={onSave}
        setNote={setNote}
      />
      <ClearTaskInstanceDialog
        onClose={() => setClearOpen(false)}
        open={clearOpen}
        taskInstance={taskInstance}
      />
    </Box>
  );
};
