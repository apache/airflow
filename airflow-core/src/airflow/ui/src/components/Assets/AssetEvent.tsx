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
import { Box, Text, HStack } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { FiDatabase } from "react-icons/fi";
import { Link } from "react-router-dom";

import type { AssetEventResponse } from "openapi/requests/types.gen";

import { Tooltip } from "src/system-components";

import Time from "src/components/Time";

import { getTaskInstanceLink } from "src/utils/links";

import RenderedJsonField from "../RenderedJsonField";
import { TriggeredRuns } from "./TriggeredRuns";

export const AssetEvent = ({
  assetId,
  event,
}: {
  readonly assetId?: number;
  readonly event: AssetEventResponse;
}) => {
  const { t: translate } = useTranslation("dashboard");
  const { t: rootTranslate } = useTranslation();
  let source = "";

  const { from_rest_api: fromRestAPI, from_trigger: fromTrigger, ...extra } = event.extra ?? {};

  if (fromRestAPI === true) {
    source = "API";
  } else if (fromTrigger === true) {
    source = "Trigger";
  }

  return (
    <Box borderBottomWidth={1} fontSize={13} pb={2}>
      <Text fontWeight="bold">
        <Time datetime={event.timestamp} />
      </Text>
      {Boolean(assetId) ? undefined : (
        <HStack>
          <Box>
            <FiDatabase />
          </Box>
          <Tooltip
            content={
              <div>
                <Text>
                  {translate("group")}: {event.group ?? ""}
                </Text>
                <Text>
                  {translate("uri")}: {event.uri ?? ""}
                </Text>
              </div>
            }
            showArrow
          >
            <Link to={`/assets/${event.asset_id}`}>
              <Box color="fg.info" overflowWrap="anywhere" padding={0}>
                {event.name ?? ""}
              </Box>
            </Link>
          </Tooltip>
        </HStack>
      )}
      <HStack flexWrap="wrap">
        <Box>{translate("source")}: </Box>
        {source === "" ? (
          <Link
            to={getTaskInstanceLink({
              dag_id: event.source_dag_id ?? "",
              dag_run_id: event.source_run_id ?? "",
              map_index: event.source_map_index,
              region_id: event.source_region_id ?? undefined,
              region_index: event.source_region_index ?? undefined,
              task_id: event.source_task_id ?? "",
            })}
          >
            <Box color="fg.info" overflowWrap="anywhere" padding={0}>
              {event.source_dag_id}
            </Box>
          </Link>
        ) : (
          source
        )}
      </HStack>
      {event.source_dag_run === null || event.source_dag_run === undefined ? undefined : (
        <HStack flexWrap="wrap">
          <Box>{translate("sourceDagRun")}: </Box>
          <Link to={`/dags/${event.source_dag_run.dag_id}/runs/${event.source_dag_run.run_id}`}>
            <Box color="fg.info" overflowWrap="anywhere" padding={0}>
              <Time datetime={event.source_dag_run.logical_date ?? event.source_dag_run.run_after} />
            </Box>
          </Link>
        </HStack>
      )}
      <HStack>
        <TriggeredRuns dagRuns={event.created_dagruns} />
      </HStack>
      {
        // eslint-disable-next-line no-eq-null, eqeqeq
        event.partition_key == null ? undefined : (
          <HStack>
            <Text>
              {rootTranslate("dagRun.partitionKey")}: {event.partition_key}
            </Text>
          </HStack>
        )
      }
      {Object.keys(extra).length >= 1 ? <RenderedJsonField collapsed content={extra} /> : undefined}
    </Box>
  );
};
