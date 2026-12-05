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

import { Button, HStack, Stack, Text, useDisclosure, type BadgeProps } from "@chakra-ui/react";
import type { DagSchedulingState } from "openapi/requests/types.gen";
import { useTranslation } from "react-i18next";
import { MdHourglassTop } from "react-icons/md";

import { Popover } from "src/system-components";
import { useConfig } from "src/queries/useConfig";
import { useTogglePause } from "src/queries/useTogglePause";

import { ConfirmationModal } from "./ConfirmationModal";
import { StateBadge } from "./StateBadge";

type Props = {
  readonly dagId: string;
  readonly dagDisplayName?: string;
} & BadgeProps;

export const DrainingBadge = ({ dagId, dagDisplayName, ...props }: Props) => {
  const { t: translate } = useTranslation(["common", "dags"]);
  const { onClose, onOpen, open } = useDisclosure();
  const { isPending, mutate } = useTogglePause({ dagId });
  const showConfirmation = Boolean(useConfig("require_confirmation_dag_change"));
  const [pendingState, setPendingState] = useState<DagSchedulingState>();
  const displayName = dagDisplayName ?? dagId;

  const runStateChange = (nextState: DagSchedulingState) => {
    if (showConfirmation) {
      setPendingState(nextState);
      onOpen();
      return;
    }
    mutate({ dagId, requestBody: { scheduling_state: nextState } });
  };

  const onConfirm = () => {
    if (pendingState !== undefined) {
      mutate({ dagId, requestBody: { scheduling_state: pendingState } });
    }
  };

  const onOpenChange = () => {
    setPendingState(undefined);
    onClose();
  };

  const actionLabel = pendingState === "paused" ? translate("common:pause") : translate("common:unpause");

  return (
    <>
      <Popover.Root lazyMount unmountOnExit>
        <Popover.Trigger asChild>
          <StateBadge
            as="button"
            colorPalette="warning"
            cursor="pointer"
            data-testid="draining-badge"
            variant="subtle"
            {...props}
          >
            <MdHourglassTop />
            {translate("dags:draining.label")}
          </StateBadge>
        </Popover.Trigger>
        <Popover.Content maxW="340px" width="fit-content">
          <Popover.Arrow />
          <Popover.Body>
            <Stack gap={2}>
              <Text data-testid="draining-explanation" fontSize="sm">
                {translate("dags:schedulingBanner.message")}
              </Text>
              <HStack gap={2}>
                <Button
                  data-testid="banner-cancel-drain"
                  loading={isPending}
                  onClick={() => runStateChange("active")}
                  size="xs"
                  variant="outline"
                >
                  {translate("dags:schedulingActions.cancelDrain")}
                </Button>
                <Button
                  data-testid="banner-pause-now"
                  loading={isPending}
                  onClick={() => runStateChange("paused")}
                  size="xs"
                  variant="outline"
                >
                  {translate("dags:schedulingActions.pauseNow")}
                </Button>
              </HStack>
            </Stack>
          </Popover.Body>
        </Popover.Content>
      </Popover.Root>
      <ConfirmationModal
        header={`${actionLabel} ${displayName}?`}
        onConfirm={onConfirm}
        onOpenChange={onOpenChange}
        open={open}
      />
    </>
  );
};
