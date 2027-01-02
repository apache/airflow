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
import { Badge } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { MdPause } from "react-icons/md";

import type { TaskInstanceState, TriggerStatus } from "openapi/requests/types.gen";

import { Tooltip } from "src/system-components";

import { StateBadge, type Props as StateBadgeProps } from "src/components/StateBadge";

// Drawn in the colour and icon of the task state that reads the same, so a failing trigger looks
// like a failed task and a running one like a running task, in light and dark mode alike.
const taskStates: Partial<Record<TriggerStatus, TaskInstanceState>> = {
  failing: "failed",
  // It failed and nothing uses it any more: kept for a while, then deleted.
  finished: "removed",
  // Its triggerer stopped sending heartbeats; another triggerer picks it up again.
  orphaned: "up_for_retry",
  pending: "queued",
  running: "running",
};

const labelKeys: Record<TriggerStatus, string> = {
  failing: "browse:triggers.status.failing",
  finished: "browse:triggers.status.finished",
  orphaned: "browse:triggers.status.orphaned",
  paused: "browse:triggers.status.paused",
  pending: "common:states.pending",
  running: "common:states.running",
};

const hintKeys: Partial<Record<TriggerStatus, string>> = {
  finished: "browse:triggers.statusHint.finished",
  orphaned: "browse:triggers.statusHint.orphaned",
};

type Props = {
  /** The status is a single watcher's, which is paused on its own while its trigger can run for others. */
  readonly isWatcherStatus?: boolean;
  readonly status: TriggerStatus;
} & Omit<StateBadgeProps, "state">;

export const TriggerStatusBadge = ({ isWatcherStatus = false, status, ...rest }: Props) => {
  const { t: translate } = useTranslation(["browse", "common"]);

  if (status === "paused") {
    const pausedBadge = (
      <Badge
        borderRadius="full"
        colorPalette="none"
        data-testid="trigger-status-badge"
        fontSize="sm"
        px={2}
        py={1}
        variant="solid"
        {...rest}
      >
        <MdPause />
        {translate(labelKeys[status])}
      </Badge>
    );

    return (
      <Tooltip
        content={translate(
          isWatcherStatus ? "browse:triggers.statusHint.watcherPaused" : "browse:triggers.statusHint.paused",
        )}
      >
        {pausedBadge}
      </Tooltip>
    );
  }

  const badge = (
    <StateBadge data-testid="trigger-status-badge" state={taskStates[status]} {...rest}>
      {translate(labelKeys[status])}
    </StateBadge>
  );

  const hint = hintKeys[status];

  return hint === undefined ? badge : <Tooltip content={translate(hint)}>{badge}</Tooltip>;
};
