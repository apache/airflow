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
import { useDisclosure } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";

import { Switch, Tooltip, type SwitchProps } from "src/system-components";

import { useConfig } from "src/queries/useConfig";
import { useTogglePauseWatcher } from "src/queries/useTogglePauseWatcher";

import { ConfirmationModal } from "./ConfirmationModal";

type Props = {
  readonly assetId: number;
  readonly isPaused: boolean;
  readonly triggerId: number;
  readonly watcherName: string;
} & SwitchProps;

export const TogglePauseWatcher = ({
  assetId,
  disabled,
  isPaused,
  triggerId,
  watcherName,
  ...rest
}: Props) => {
  const { onClose, onOpen, open } = useDisclosure();
  const { t: translate } = useTranslation(["common", "assets"]);
  const { isPending, mutate } = useTogglePauseWatcher();
  const showConfirmation = Boolean(useConfig("require_confirmation_dag_change"));

  const togglePause = () => {
    mutate({
      assetId,
      requestBody: { is_paused: !isPaused },
      triggerId,
    });
  };

  const handleCheckedChange = () => {
    if (showConfirmation) {
      onOpen();
    } else {
      togglePause();
    }
  };

  const action = isPaused ? translate("common:unpause") : translate("common:pause");
  const label = `${action} ${watcherName}`;

  return (
    <>
      <Tooltip content={label}>
        <Switch
          aria-label={label}
          checked={!isPaused}
          data-testid="toggle-pause-watcher"
          disabled={isPending || disabled}
          onCheckedChange={handleCheckedChange}
          size="sm"
          {...rest}
        />
      </Tooltip>
      <ConfirmationModal header={`${label}?`} onConfirm={togglePause} onOpenChange={onClose} open={open} />
    </>
  );
};
