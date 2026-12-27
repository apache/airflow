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
import type { MouseEvent } from "react";

import { Badge, Box, Flex } from "@chakra-ui/react";
import { Link, useLocation, useParams, useSearchParams } from "react-router-dom";

import type { LightGridTaskInstanceSummary } from "openapi/requests/types.gen";

import { StateIcon } from "src/components/StateIcon";
import TaskInstanceTooltip from "src/components/TaskInstanceTooltip";

import { useColorMode } from "src/context/colorMode";
import { setExecutionCoordinates, stripExecutionParams } from "src/utils/executionParams";
import { buildTaskInstanceUrl } from "src/utils/links";
import { sortStateEntries } from "src/utils/stateUtils";

import { IterationProgressPie } from "./IterationProgressPie";
import { NOTE_GRADIENT, SELECTED_TASK_OUTLINE_COLOR, TASK_BAR_HEIGHT_PX } from "./constants";

const BACK_CARD_OFFSET_PX = 2.5;
const STACK_GAP_SHADOW = "0.5px 0.5px 0 0 var(--chakra-colors-bg)";
const buildBackCardShadow = (state: string) =>
  `${STACK_GAP_SHADOW}, ${BACK_CARD_OFFSET_PX}px ${BACK_CARD_OFFSET_PX}px 0 0 var(--chakra-colors-${state}-solid)`;

type Props = {
  readonly dagId: string;
  readonly hasNote?: boolean;
  /** The expanded mapped task's selected map index is listed, so its row carries the selection. */
  readonly hasSelectedMapRow?: boolean;
  readonly instance: LightGridTaskInstanceSummary;
  readonly isGroup?: boolean;
  readonly isMapped?: boolean | null;
  // Set only while cells are multi-selected, and then it alone decides which cells are outlined.
  readonly isMultiSelected?: boolean;
  readonly label: string;
  readonly loopMaxIterations?: number | null;
  readonly onClick?: (event: MouseEvent<HTMLAnchorElement>) => void;
  readonly runId: string;
  readonly taskId: string;
};

export const GridTI = ({
  dagId,
  hasNote = false,
  hasSelectedMapRow = false,
  instance,
  isGroup,
  isMapped,
  isMultiSelected,
  loopMaxIterations,
  onClick,
  runId,
  taskId,
}: Props) => {
  const {
    groupId: selectedGroupId,
    mapIndex: selectedMapIndex,
    runId: selectedRunId,
    taskId: selectedTaskId,
  } = useParams();
  const { colorMode = "light" } = useColorMode();
  const location = useLocation();

  const [searchParams] = useSearchParams();

  const hasTaskInstance = instance.dag_version_number !== null && instance.dag_version_number !== undefined;
  const taskUrl = hasTaskInstance
    ? buildTaskInstanceUrl({
        currentPathname: location.pathname,
        dagId,
        isGroup,
        isMapped: Boolean(isMapped),
        // Switching runs on the same mapped task keeps the selected map index.
        mapIndex: isMapped && selectedTaskId === taskId ? selectedMapIndex : undefined,
        runId,
        taskId,
      })
    : `/dags/${dagId}/tasks/${isGroup ? "group/" : ""}${taskId}`;

  const redirectionSearch = setExecutionCoordinates(
    stripExecutionParams(searchParams),
    instance.latest_region_id,
    instance.latest_region_index,
  ).toString();

  const isSelectedRow = (selectedTaskId === taskId && !hasSelectedMapRow) || selectedGroupId === taskId;
  const isSelectedTaskInstance = isMultiSelected ?? (selectedRunId === runId && isSelectedRow);
  const selectedOutlineColor = SELECTED_TASK_OUTLINE_COLOR[colorMode];
  const isStacked = Boolean(isMapped) || Boolean(isGroup);
  const frontCardState = instance.state ?? "none";
  const backCardState = isStacked
    ? (sortStateEntries(instance.child_states).find(([state]) => state !== frontCardState)?.[0] ??
      frontCardState)
    : undefined;
  const badgeSize = `${isStacked ? TASK_BAR_HEIGHT_PX - 1 : TASK_BAR_HEIGHT_PX}px`;
  const stackPadding = isStacked ? `${BACK_CARD_OFFSET_PX}px` : undefined;
  // Only while it runs: in any other state the progress is an earlier attempt's, and the icon tells more.
  const iterationProgress = instance.state === "running" ? instance.iteration_progress : undefined;

  return (
    <Flex
      alignItems="center"
      bg={isSelectedRow ? "brand.emphasized" : undefined}
      data-run-id={runId}
      data-selected={isSelectedRow}
      data-task-id={taskId}
      height="20px"
      id={`task-${taskId.replaceAll(".", "-")}`}
      justifyContent="center"
      key={taskId}
      position="relative"
      py={0}
      transition="background-color 0.2s"
      width="18px"
    >
      <TaskInstanceTooltip
        loopMaxIterations={loopMaxIterations}
        openDelay={500}
        positioning={{ placement: "bottom" }}
        runId={runId}
        taskInstance={instance}
      >
        <Box
          as="span"
          borderRadius="sm"
          display="flex"
          outlineColor={isSelectedTaskInstance ? selectedOutlineColor : undefined}
          outlineOffset={isStacked ? "0px" : "1px"}
          outlineStyle={isSelectedTaskInstance ? "solid" : undefined}
          outlineWidth={isSelectedTaskInstance ? "2px" : undefined}
          pb={stackPadding}
          pr={stackPadding}
          transition="outline-color 0.2s"
        >
          <Link
            data-testid={`grid-${runId}-${taskId}`}
            id={`grid-${runId}-${taskId}`}
            onClick={onClick}
            replace
            to={{
              pathname: taskUrl,
              search: redirectionSearch,
            }}
          >
            <Badge
              alignItems="center"
              borderRadius="sm"
              colorPalette={frontCardState}
              data-selected={isSelectedTaskInstance || undefined}
              data-testid="task-state-badge"
              display="flex"
              height={badgeSize}
              justifyContent="center"
              minH={0}
              overflow="hidden"
              p={0}
              style={{
                background: hasNote ? NOTE_GRADIENT : undefined,
                boxShadow: backCardState === undefined ? undefined : buildBackCardShadow(backCardState),
              }}
              variant="solid"
              width={badgeSize}
            >
              {iterationProgress === undefined || iterationProgress === null ? (
                <StateIcon size={10} state={instance.state} />
              ) : (
                <IterationProgressPie progress={iterationProgress} />
              )}
            </Badge>
          </Link>
        </Box>
      </TaskInstanceTooltip>
    </Flex>
  );
};
