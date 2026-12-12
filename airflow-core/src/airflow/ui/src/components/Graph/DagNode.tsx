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
import { Flex, HStack, LinkOverlay, Text } from "@chakra-ui/react";
import type { NodeProps, Node as NodeType } from "@xyflow/react";
import { Link as RouterLink } from "react-router-dom";

import { useDagRunServiceGetDagRuns, useDagServiceGetDag } from "openapi/queries";

import { TogglePause } from "src/components/TogglePause";

import { DagIcon } from "src/assets/DagIcon";
import { useAutoRefresh } from "src/utils";

import { NodeWrapper } from "./NodeWrapper";
import type { CustomNodeProps } from "./reactflowUtils";

export const DagNode = ({
  data: { height, isOpen, isSelected, label, team, width },
}: NodeProps<NodeType<CustomNodeProps, "dag">>) => {
  const refetchInterval = useAutoRefresh({ dagId: label });
  const { data: dag } = useDagServiceGetDag({ dagId: label }, undefined, {
    refetchInterval: (query) => query.state.data?.scheduling_state === "draining" && refetchInterval,
  });
  const { data: unfinishedRuns } = useDagRunServiceGetDagRuns(
    { dagId: label, limit: 1, state: ["queued", "running"] },
    undefined,
    { enabled: dag?.scheduling_state === "active" },
  );

  return (
    <NodeWrapper>
      <Flex
        bg={isOpen ? "bg.muted" : "bg"}
        borderColor={isSelected ? "border.inverted" : "border"}
        borderRadius={5}
        borderWidth={isSelected ? 4 : 2}
        cursor="default"
        flexDirection="column"
        height={`${height}px`}
        px={3}
        py={1}
        width={`${width}px`}
      >
        <HStack alignItems="center" justifyContent="space-between">
          <DagIcon />
          <TogglePause
            dagId={dag?.dag_id ?? label}
            disabled={!Boolean(dag)}
            hasUnfinishedRuns={unfinishedRuns === undefined ? undefined : unfinishedRuns.dag_runs.length > 0}
            isPaused={dag?.is_paused}
            isPauseLocked={dag?.is_pause_locked}
            schedulingState={dag?.scheduling_state}
            style={{ zIndex: 2 }}
          />
        </HStack>
        <LinkOverlay asChild>
          <RouterLink to={`/dags/${dag?.dag_id ?? label}`}>{dag?.dag_display_name ?? label}</RouterLink>
        </LinkOverlay>
        {team !== undefined && team !== null ? (
          <Text
            color="fg.muted"
            fontSize="xs"
            fontStyle="italic"
            overflow="hidden"
            textOverflow="ellipsis"
            whiteSpace="nowrap"
          >
            {team}
          </Text>
        ) : undefined}
      </Flex>
    </NodeWrapper>
  );
};
