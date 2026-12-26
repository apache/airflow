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
import { Flex, HStack, StackSeparator, Table, Text, VStack } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { useParams } from "react-router-dom";

import { useDagRunServiceGetDagRun, useDagRunServiceGetDagRunStats } from "openapi/queries";

import { ClipboardRoot, ClipboardIconButton } from "src/system-components";

import { DagVersionDetails } from "src/components/DagVersionDetails";
import RenderedJsonField from "src/components/RenderedJsonField";
import { RunTypeIcon } from "src/components/RunTypeIcon";
import { StateBadge } from "src/components/StateBadge";
import { TeamName } from "src/components/TeamName";
import Time from "src/components/Time";

import { useShowTeam } from "src/hooks/useShowTeam";
import { hasDagRunConfig, isStatePending, useAutoRefresh, useDurationFormat } from "src/utils";
import { DEFAULT_DATETIME_FORMAT_WITH_OFFSET } from "src/utils/datetimeUtils";

export const Details = () => {
  const { t: translate } = useTranslation(["common", "components"]);
  const { formatElapsed, renderDuration } = useDurationFormat();
  const { dagId = "", runId = "" } = useParams();

  const refetchInterval = useAutoRefresh({ dagId });

  const { data: dagRun } = useDagRunServiceGetDagRun(
    {
      dagId,
      dagRunId: runId,
    },
    undefined,
    { refetchInterval: (query) => isStatePending(query.state.data?.state) && refetchInterval },
  );

  const { data: dagRunStats } = useDagRunServiceGetDagRunStats({ dagId, dagRunId: runId });

  const showTeam = useShowTeam(dagRun?.team_name);

  if (!dagRun) {
    return undefined;
  }

  return (
    <Table.Root striped>
      <Table.Body>
        <Table.Row>
          <Table.Cell>{translate("dagRun.conf")}</Table.Cell>
          <Table.Cell>
            {hasDagRunConfig(dagRun.conf) ? <RenderedJsonField content={dagRun.conf} /> : undefined}
          </Table.Cell>
        </Table.Row>
        <Table.Row>
          <Table.Cell>{translate("state")}</Table.Cell>
          <Table.Cell data-testid="dag-run-state">
            <Flex gap={1}>
              <StateBadge state={dagRun.state} />
              {translate(`common:states.${dagRun.state}`)}
            </Flex>
          </Table.Cell>
        </Table.Row>
        <Table.Row>
          <Table.Cell>{translate("runId")}</Table.Cell>
          <Table.Cell>
            <HStack>
              {dagRun.dag_run_id}
              <ClipboardRoot value={dagRun.dag_run_id}>
                <ClipboardIconButton />
              </ClipboardRoot>
            </HStack>
          </Table.Cell>
        </Table.Row>
        <Table.Row>
          <Table.Cell>{translate("dagRun.runType")}</Table.Cell>
          <Table.Cell>
            <HStack>
              <RunTypeIcon runType={dagRun.run_type} />
              <Text>{translate(`runTypes.${dagRun.run_type}`)}</Text>
            </HStack>
          </Table.Cell>
        </Table.Row>
        {showTeam ? (
          <Table.Row>
            <Table.Cell>{translate("dagDetails.team")}</Table.Cell>
            <Table.Cell>
              <TeamName teamName={dagRun.team_name} />
            </Table.Cell>
          </Table.Row>
        ) : undefined}
        <Table.Row>
          <Table.Cell>{translate("duration")}</Table.Cell>
          <Table.Cell>{formatElapsed(dagRun.start_date, dagRun.end_date)}</Table.Cell>
        </Table.Row>
        {dagRunStats?.duration ? (
          <Table.Row>
            <Table.Cell>{translate("dagRun.expectedDuration")}</Table.Cell>
            <Table.Cell>
              <VStack align="start" gap={1}>
                <Text>
                  {translate("dagRun.durationStats.mean")}: {renderDuration(dagRunStats.duration.mean)}
                </Text>
                {dagRunStats.duration.mode !== null && (
                  <Text>
                    {translate("dagRun.durationStats.mode")}: {renderDuration(dagRunStats.duration.mode)}
                  </Text>
                )}
                {/* eslint-disable i18next/no-literal-string -- P-values are technical abbreviations not subject to translation */}
                <Text>P50: {renderDuration(dagRunStats.duration.p50)}</Text>
                <Text>P90: {renderDuration(dagRunStats.duration.p90)}</Text>
                <Text>P95: {renderDuration(dagRunStats.duration.p95)}</Text>
                <Text>P99: {renderDuration(dagRunStats.duration.p99)}</Text>
                {/* eslint-enable i18next/no-literal-string */}
              </VStack>
            </Table.Cell>
          </Table.Row>
        ) : undefined}
        <Table.Row>
          <Table.Cell>{translate("dagRun.lastSchedulingDecision")}</Table.Cell>
          <Table.Cell>
            <Time datetime={dagRun.last_scheduling_decision} format={DEFAULT_DATETIME_FORMAT_WITH_OFFSET} />
          </Table.Cell>
        </Table.Row>
        <Table.Row>
          <Table.Cell>{translate("dagRun.queuedAt")}</Table.Cell>
          <Table.Cell>
            <Time datetime={dagRun.queued_at} format={DEFAULT_DATETIME_FORMAT_WITH_OFFSET} />
          </Table.Cell>
        </Table.Row>
        <Table.Row>
          <Table.Cell>{translate("startDate")}</Table.Cell>
          <Table.Cell>
            <Time datetime={dagRun.start_date} format={DEFAULT_DATETIME_FORMAT_WITH_OFFSET} />
          </Table.Cell>
        </Table.Row>
        <Table.Row>
          <Table.Cell>{translate("endDate")}</Table.Cell>
          <Table.Cell>
            <Time datetime={dagRun.end_date} format={DEFAULT_DATETIME_FORMAT_WITH_OFFSET} />
          </Table.Cell>
        </Table.Row>
        <Table.Row>
          <Table.Cell>{translate("dagRun.dataIntervalStart")}</Table.Cell>
          <Table.Cell>
            <Time datetime={dagRun.data_interval_start} format={DEFAULT_DATETIME_FORMAT_WITH_OFFSET} />
          </Table.Cell>
        </Table.Row>
        <Table.Row>
          <Table.Cell>{translate("dagRun.dataIntervalEnd")}</Table.Cell>
          <Table.Cell>
            <Time datetime={dagRun.data_interval_end} format={DEFAULT_DATETIME_FORMAT_WITH_OFFSET} />
          </Table.Cell>
        </Table.Row>
        {dagRun.partition_date !== null && (
          <Table.Row>
            <Table.Cell>{translate("dagRun.partitionDate")}</Table.Cell>
            <Table.Cell>
              <Time datetime={dagRun.partition_date} format={DEFAULT_DATETIME_FORMAT_WITH_OFFSET} />
            </Table.Cell>
          </Table.Row>
        )}
        <Table.Row>
          <Table.Cell>{translate("dagRun.triggeredBy")}</Table.Cell>
          <Table.Cell>{dagRun.triggered_by}</Table.Cell>
        </Table.Row>
        <Table.Row>
          <Table.Cell>{translate("dagRun.triggeringUser")}</Table.Cell>
          <Table.Cell>{dagRun.triggering_user_name}</Table.Cell>
        </Table.Row>
        {dagRun.bundle_version !== null && (
          <Table.Row>
            <Table.Cell>{translate("components:versionDetails.bundleVersion")}</Table.Cell>
            <Table.Cell>{dagRun.bundle_version}</Table.Cell>
          </Table.Row>
        )}
        <Table.Row>
          <Table.Cell>{translate("dagRun.dagVersions")}</Table.Cell>
          <Table.Cell>
            <VStack separator={<StackSeparator />}>
              {dagRun.dag_versions.map((dagVersion) => (
                <DagVersionDetails dagVersion={dagVersion} key={dagVersion.id} />
              ))}
            </VStack>
          </Table.Cell>
        </Table.Row>
      </Table.Body>
    </Table.Root>
  );
};
