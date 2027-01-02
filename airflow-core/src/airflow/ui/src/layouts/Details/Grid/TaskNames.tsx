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

import { Box, chakra, Flex, Link } from "@chakra-ui/react";
import type { VirtualItem } from "@tanstack/react-virtual";
import { useTranslation } from "react-i18next";
import { FiChevronUp } from "react-icons/fi";
import { Link as RouterLink, useParams, useSearchParams } from "react-router-dom";

import type { GridTISummaries } from "openapi/requests";

import { MappedPager } from "src/components/MappedPager";
import { TaskName } from "src/components/TaskName";

import { useGroups } from "src/context/groups";
import { useMappedExpansion } from "src/hooks/useMappedExpansion";
import { setExecutionCoordinates, stripExecutionParams } from "src/utils/executionParams";

import { ROW_HEIGHT } from "./constants";
import { isTaskRowSelected, type GridTask } from "./utils";

type Props = {
  /** Run a map index row opens in when none is selected: the newest in the grid. */
  readonly defaultRunId?: string;
  readonly depth?: number;
  readonly nodes: Array<GridTask>;
  readonly onRowClick?: () => void;
  readonly tiSummaries?: GridTISummaries;
  readonly unexpandedMappedTaskIds?: ReadonlySet<string>;
  readonly virtualItems?: Array<VirtualItem>;
};

const indent = (depth: number) => `${depth * 0.75 + 0.5}rem`;

export const TaskNames = ({
  defaultRunId,
  nodes,
  onRowClick,
  tiSummaries,
  unexpandedMappedTaskIds,
  virtualItems,
}: Props) => {
  const { t: translate } = useTranslation("dag");
  const { toggleGroupId } = useGroups();
  const { setPage, toggle: toggleMappedTask } = useMappedExpansion();
  const { dagId = "", groupId, mapIndex, runId: selectedRunId, taskId } = useParams();
  const [searchParams] = useSearchParams();

  const handleToggleGroup = (event: MouseEvent<HTMLSpanElement>) => {
    event.preventDefault();
    event.stopPropagation();
    const groupNodeId = event.currentTarget.dataset.groupId;

    if (groupNodeId !== undefined) {
      toggleGroupId(groupNodeId);
    }
  };

  const onClick = (event: MouseEvent<HTMLSpanElement>) => {
    const groupNodeId = event.currentTarget.dataset.groupId;

    if (groupNodeId === undefined || groupNodeId === "") {
      return;
    }

    const id = groupNodeId;
    const isViewingSameGroup = typeof groupId === "string" && groupId === id;

    if (isViewingSameGroup) {
      toggleGroupId(id);
    }
    onRowClick?.();
  };

  const baseSearchParams = stripExecutionParams(searchParams);
  // A task inside a loop has one row per iteration, so its link needs a coordinate or the API
  // cannot say which one is meant. The grid shows the task once, so point at the newest.
  const searchFor = (nodeId: string) => {
    const summary = tiSummaries?.task_instances.find((taskInstance) => taskInstance.task_id === nodeId);

    return setExecutionCoordinates(
      new URLSearchParams(baseSearchParams),
      summary?.latest_region_id,
      summary?.latest_region_index,
    ).toString();
  };

  // If virtualItems is provided, use virtualization; otherwise render all items
  const itemsToRender =
    virtualItems ?? nodes.map((_, index) => ({ index, size: ROW_HEIGHT, start: index * ROW_HEIGHT }));

  return (
    <>
      {itemsToRender.map((virtualItem) => {
        const node = nodes[virtualItem.index];

        if (!node) {
          return undefined;
        }

        const isSelected = isTaskRowSelected(node, { groupId, mapIndex, taskId });
        // A map index of a mapped task group, or a task group inside one: a heading over the rows below.
        const isMapGroupRow = node.mapGroupLeafIds !== undefined;

        return (
          <Box
            bg={isSelected ? "brand.emphasized" : undefined}
            borderBottomWidth={1}
            borderColor={node.isGroup ? "border.emphasized" : "border"}
            borderTopWidth={virtualItem.index === 0 ? 1 : 0}
            cursor="pointer"
            data-node-id={node.id}
            data-selected={isSelected}
            data-task-id={node.id}
            data-testid={`task-${node.id.replaceAll(".", "-")}`}
            height={`${ROW_HEIGHT}px`}
            id={`task-${node.id.replaceAll(".", "-")}`}
            key={node.id}
            left={0}
            position="absolute"
            right={0}
            top={0}
            transform={`translateY(${virtualItem.start}px)`}
            transition="background-color 0.2s"
          >
            {isMapGroupRow ? (
              <Flex alignItems="center" width="100%">
                <TaskName
                  fontSize="sm"
                  fontWeight="normal"
                  isGroup={node.isOpen !== undefined}
                  label={node.label}
                  paddingLeft={indent(node.depth)}
                />
                {node.isOpen === undefined ? undefined : (
                  // A task group inside a mapped task group opens and closes under every map index at once.
                  <chakra.span
                    _focus={{ outline: "none" }}
                    alignItems="center"
                    aria-label={translate("grid.buttons.toggleGroup")}
                    cursor="pointer"
                    data-group-id={node.mapSourceId}
                    display="inline-flex"
                    ml={1}
                    onClick={handleToggleGroup}
                    px={1}
                  >
                    <FiChevronUp
                      size={16}
                      style={{
                        transform: `rotate(${node.isOpen ? 0 : 180}deg)`,
                        transition: "transform 0.5s",
                      }}
                    />
                  </chakra.span>
                )}
              </Flex>
            ) : node.mapParent === undefined ? (
              node.isGroup ? (
                <Flex alignItems="center" width="100%">
                  <Link
                    _hover={{ textDecoration: "none" }}
                    asChild
                    data-testid={node.id}
                    display="block"
                    flex={1}
                    minW={0}
                  >
                    <RouterLink
                      data-group-id={node.id}
                      onClick={onClick}
                      replace
                      style={{ outline: "none" }}
                      to={{
                        pathname: `/dags/${dagId}/tasks/group/${node.id}`,
                        search: searchFor(node.id),
                      }}
                    >
                      <Flex alignItems="center" width="100%">
                        <TaskName
                          fontSize="sm"
                          fontWeight="normal"
                          isGroup={true}
                          isLoop={Boolean(node.is_loop)}
                          isMapped={Boolean(node.is_mapped)}
                          label={node.label}
                          paddingLeft={indent(node.depth)}
                          setupTeardownType={node.setup_teardown_type}
                        />
                        <chakra.span
                          _focus={{ outline: "none" }}
                          alignItems="center"
                          aria-label={translate("grid.buttons.toggleGroup")}
                          cursor="pointer"
                          data-group-id={node.id}
                          display="inline-flex"
                          ml={1}
                          onClick={handleToggleGroup}
                          px={1}
                        >
                          <FiChevronUp
                            size={16}
                            style={{
                              transform: `rotate(${node.isOpen ? 0 : 180}deg)`,
                              transition: "transform 0.5s",
                            }}
                          />
                        </chakra.span>
                      </Flex>
                    </RouterLink>
                  </Link>
                  {node.isMappedOpen === true ? (
                    <MappedPager
                      onPageChange={(page) => setPage(node.id, page)}
                      page={node.mapPage ?? 0}
                      pageCount={node.mapPageCount ?? 0}
                    />
                  ) : undefined}
                </Flex>
              ) : (
                <Flex alignItems="center" width="100%">
                  <Link _hover={{ textDecoration: "none" }} asChild data-testid={node.id} display="inline">
                    <RouterLink
                      onClick={onRowClick}
                      replace
                      to={{
                        pathname: `/dags/${dagId}/tasks/${node.id}`,
                        search: searchFor(node.id),
                      }}
                    >
                      <TaskName
                        fontSize="sm"
                        fontWeight="normal"
                        isMapped={Boolean(node.is_mapped)}
                        label={node.label}
                        paddingLeft={indent(node.depth)}
                        setupTeardownType={node.setup_teardown_type}
                      />
                    </RouterLink>
                  </Link>
                  {node.is_mapped === true && unexpandedMappedTaskIds?.has(node.id) !== true ? (
                    <>
                      <chakra.button
                        aria-label={translate("grid.buttons.toggleMappedTask")}
                        cursor="pointer"
                        display="inline-flex"
                        ml={1}
                        onClick={(event: MouseEvent<HTMLButtonElement>) => {
                          event.stopPropagation();
                          toggleMappedTask(node.id);
                        }}
                        px={1}
                        type="button"
                      >
                        <FiChevronUp
                          size={16}
                          style={{
                            transform: `rotate(${node.isMappedOpen === true ? 0 : 180}deg)`,
                            transition: "transform 0.5s",
                          }}
                        />
                      </chakra.button>
                      <MappedPager
                        onPageChange={(page) => setPage(node.id, page)}
                        page={node.mapPage ?? 0}
                        pageCount={node.mapPageCount ?? 0}
                      />
                    </>
                  ) : undefined}
                </Flex>
              )
            ) : (
              <Link _hover={{ textDecoration: "none" }} asChild data-testid={node.id} display="inline">
                <RouterLink
                  onClick={onRowClick}
                  replace
                  to={{
                    pathname: `/dags/${dagId}/runs/${selectedRunId ?? defaultRunId ?? ""}/tasks/${node.mapParent}/mapped/${node.mapIndex}`,
                    search: baseSearchParams.toString(),
                  }}
                >
                  <TaskName
                    color="fg.muted"
                    fontSize="sm"
                    fontWeight="normal"
                    label={node.label}
                    paddingLeft={indent(node.depth)}
                  />
                </RouterLink>
              </Link>
            )}
          </Box>
        );
      })}
    </>
  );
};
