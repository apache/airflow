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

import { Badge, Box, Button, Flex, HStack, Link, Stack, Text } from "@chakra-ui/react";
import type { TFunction } from "i18next";
import { useTranslation } from "react-i18next";
import { Link as RouterLink, useParams } from "react-router-dom";

import { useAssetServiceGetAssetDeadlines } from "openapi/queries";
import type { AssetDeadlineAlertResponse, AssetDeadlineInstanceResponse } from "openapi/requests/types.gen";

import { ProgressBar } from "src/system-components";

import { ErrorAlert } from "src/components/ErrorAlert";
import Time from "src/components/Time";

const MAX_VISIBLE_DEADLINES = 25;

const hasText = (value: string | null | undefined): value is string =>
  value !== null && value !== undefined && value !== "";

const formatSeconds = (totalSeconds: number): string => {
  const abs = Math.abs(Math.floor(totalSeconds));
  const days = Math.floor(abs / 86_400);
  const hours = Math.floor((abs % 86_400) / 3600);
  const minutes = Math.floor((abs % 3600) / 60);
  const seconds = abs % 60;
  const parts: Array<string> = [];

  if (days > 0) {
    parts.push(`${days}d`);
  }
  if (hours > 0) {
    parts.push(`${hours}h`);
  }
  if (minutes > 0) {
    parts.push(`${minutes}m`);
  }
  if (seconds > 0) {
    parts.push(`${seconds}s`);
  }

  return parts.length > 0 ? parts.join(" ") : "0s";
};

const formatAlertRule = (alert: AssetDeadlineAlertResponse, translate: TFunction): string | null => {
  if (hasText(alert.cron)) {
    return translate("assets:deadlines.cronLabel", { cron: alert.cron });
  }

  if (hasText(alert.interval_variable_key)) {
    return translate("assets:deadlines.intervalLabel", {
      interval: translate("assets:deadlines.variableInterval", { key: alert.interval_variable_key }),
    });
  }

  if (typeof alert.interval === "number" && Number.isFinite(alert.interval)) {
    return translate("assets:deadlines.intervalLabel", {
      interval: formatSeconds(alert.interval),
    });
  }

  return null;
};

const compareDeadlineTimeDesc = (
  first: AssetDeadlineInstanceResponse,
  second: AssetDeadlineInstanceResponse,
): number => {
  const firstTime = Date.parse(first.deadline_time);
  const secondTime = Date.parse(second.deadline_time);

  if (Number.isNaN(firstTime) || Number.isNaN(secondTime)) {
    return second.deadline_time.localeCompare(first.deadline_time);
  }

  return secondTime - firstTime;
};

type DagLinkProps = {
  readonly dagId?: string | null;
  readonly fontSize?: string;
};

const DagLink = ({ dagId, fontSize }: DagLinkProps) => {
  const { t: translate } = useTranslation("assets");

  if (!hasText(dagId)) {
    return (
      <Text color="fg.muted" fontSize={fontSize} fontWeight="medium" truncate>
        {translate("assets:deadlines.unknownDag")}
      </Text>
    );
  }

  return (
    <Link
      asChild
      color="fg.info"
      display="block"
      fontSize={fontSize}
      fontWeight="medium"
      minW={0}
      overflow="hidden"
      textOverflow="ellipsis"
      title={dagId}
      whiteSpace="nowrap"
    >
      <RouterLink to={`/dags/${dagId}`}>{dagId}</RouterLink>
    </Link>
  );
};

const AlertRoleBadge = ({ isProducer }: { readonly isProducer?: boolean }) => {
  const { t: translate } = useTranslation("assets");
  const producer = Boolean(isProducer);

  return (
    <Badge
      colorPalette={producer ? "green" : "gray"}
      flexShrink={0}
      size="sm"
      variant={producer ? "solid" : "subtle"}
    >
      {producer ? translate("assets:deadlines.contractBadge") : translate("assets:deadlines.consumerBadge")}
    </Badge>
  );
};

export const AssetDeadlines = () => {
  const { t: translate } = useTranslation(["assets", "common"]);
  const { assetId: rawAssetId } = useParams();
  const assetId = rawAssetId === undefined ? 0 : parseInt(rawAssetId, 10);
  const [showAllDeadlines, setShowAllDeadlines] = useState(false);

  const { data, error, isLoading } = useAssetServiceGetAssetDeadlines({ assetId }, undefined, {
    enabled: Boolean(rawAssetId),
  });

  const alerts = data?.alerts ?? [];
  const deadlines = data?.deadlines ?? [];
  const alertById = new Map<string, AssetDeadlineAlertResponse>(alerts.map((alert) => [alert.id, alert]));
  const sortedDeadlines = [...deadlines].sort(compareDeadlineTimeDesc);
  const hasMoreDeadlines = sortedDeadlines.length > MAX_VISIBLE_DEADLINES;
  const visibleDeadlines =
    hasMoreDeadlines && !showAllDeadlines ? sortedDeadlines.slice(0, MAX_VISIBLE_DEADLINES) : sortedDeadlines;

  return (
    <Box display="flex" flex={1} flexDirection="column" gap={4} minH={0} overflow="auto" pt={2} px={1}>
      <ProgressBar size="xs" visibility={isLoading ? "visible" : "hidden"} />
      <ErrorAlert error={error} />

      {!isLoading && error === null && alerts.length === 0 && deadlines.length === 0 ? (
        <Text color="fg.muted" fontSize="sm">
          {translate("assets:deadlines.emptyState")}
        </Text>
      ) : null}

      {alerts.length > 0 ? (
        <Stack gap={2}>
          <Text fontSize="sm" fontWeight="semibold">
            {translate("assets:deadlines.rulesHeading")}
          </Text>
          {alerts.map((alert) => (
            <Box borderColor="border.emphasized" borderRadius="md" borderWidth="1px" key={alert.id} p={3}>
              <Flex alignItems="center" gap={2} justifyContent="space-between" mb={1}>
                <HStack flex={1} gap={2} minW={0}>
                  <DagLink dagId={alert.dag_id} />
                  {hasText(alert.name) ? (
                    <Text
                      color="fg.muted"
                      fontSize="xs"
                      maxW="50%"
                      minW={0}
                      overflow="hidden"
                      textOverflow="ellipsis"
                      title={alert.name}
                      whiteSpace="nowrap"
                    >
                      ({alert.name})
                    </Text>
                  ) : null}
                </HStack>
                <AlertRoleBadge isProducer={alert.is_producer} />
              </Flex>
              <Text color="fg.muted" fontSize="xs">
                {formatAlertRule(alert, translate)}
              </Text>
            </Box>
          ))}
        </Stack>
      ) : null}

      {sortedDeadlines.length > 0 ? (
        <Stack gap={2}>
          <Text fontSize="sm" fontWeight="semibold">
            {translate("assets:deadlines.scheduledHeading")}
          </Text>
          {visibleDeadlines.map((deadline) => {
            const isResolved = deadline.missed && hasText(deadline.resolved_at);
            const isLate = Boolean(deadline.is_late) || (deadline.missed && !isResolved);
            const alert = hasText(deadline.deadline_alert_id)
              ? alertById.get(deadline.deadline_alert_id)
              : undefined;
            const isProducer = alert?.is_producer ?? deadline.is_producer;
            const hasRoleBadge = isProducer !== undefined && isProducer !== null;
            const pooledDagIds = (deadline.dag_ids ?? []).filter(hasText);
            const primaryDagId = pooledDagIds[0] ?? alert?.dag_id;
            const additionalDagCount = pooledDagIds.length > 1 ? pooledDagIds.length - 1 : 0;
            const additionalDagTitle = additionalDagCount > 0 ? pooledDagIds.slice(1).join(", ") : undefined;

            return (
              <Box borderColor="border.muted" borderRadius="md" borderWidth="1px" key={deadline.id} p={3}>
                <Flex alignItems="center" gap={2} justifyContent="space-between">
                  <Stack flex={1} gap={0.5} minW={0}>
                    {alert !== undefined || hasText(primaryDagId) || hasRoleBadge ? (
                      <HStack gap={2} minW={0}>
                        <DagLink dagId={primaryDagId} fontSize="xs" />
                        {additionalDagCount > 0 ? (
                          <Text
                            color="fg.muted"
                            flexShrink={0}
                            fontSize="xs"
                            title={additionalDagTitle}
                            whiteSpace="nowrap"
                          >
                            {translate("assets:deadlines.andMoreDags", { count: additionalDagCount })}
                          </Text>
                        ) : null}
                        {hasRoleBadge ? <AlertRoleBadge isProducer={isProducer} /> : null}
                      </HStack>
                    ) : null}
                    <HStack fontSize="xs" gap={1}>
                      <Text color="fg.muted">{translate("assets:deadlines.deadline")}:</Text>
                      <Time datetime={deadline.deadline_time} />
                    </HStack>
                    {isResolved && hasText(deadline.resolved_at) ? (
                      <HStack fontSize="xs" gap={1}>
                        <Text color="fg.muted">{translate("assets:deadlines.resolvedAt")}:</Text>
                        <Time datetime={deadline.resolved_at} />
                      </HStack>
                    ) : null}
                    {hasText(deadline.partition_key) ? (
                      <Text color="fg.muted" fontSize="xs">
                        {translate("assets:deadlines.partitionKey", { key: deadline.partition_key })}
                      </Text>
                    ) : null}
                  </Stack>
                  <Badge
                    colorPalette={isResolved ? "green" : isLate ? "red" : "blue"}
                    flexShrink={0}
                    size="sm"
                    variant="solid"
                  >
                    {isResolved
                      ? translate("assets:deadlines.resolved")
                      : isLate
                        ? translate("assets:deadlines.late")
                        : translate("assets:deadlines.pending")}
                  </Badge>
                </Flex>
              </Box>
            );
          })}
          {hasMoreDeadlines ? (
            <Button
              alignSelf="flex-start"
              onClick={() => setShowAllDeadlines((prev) => !prev)}
              size="xs"
              type="button"
              variant="ghost"
            >
              {showAllDeadlines
                ? translate("assets:deadlines.showLess")
                : translate("assets:deadlines.showAll", { count: sortedDeadlines.length })}
            </Button>
          ) : null}
        </Stack>
      ) : null}
    </Box>
  );
};
