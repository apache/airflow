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
import type { IconButtonProps } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { CgRedo } from "react-icons/cg";

import type { DAGRunResponse } from "openapi/requests/types.gen";

import { IconButton } from "src/system-components";

import { SHORTCUTS } from "src/context/keyboardShortcuts";
import { useShortcut } from "src/hooks/useShortcut";

import ClearRunDialog from "./ClearRunDialog";

type Props = {
  readonly dagRun: DAGRunResponse;
  readonly isHotkeyEnabled?: boolean;
} & IconButtonProps;

export const ClearRunButton = ({ dagRun, isHotkeyEnabled = false, ...rest }: Props) => {
  const { onClose, onOpen, open } = useDisclosure();
  const { t: translate } = useTranslation();

  useShortcut({
    ...SHORTCUTS.runActions.clearRun,
    callback: () => {
      onOpen();
    },
    options: { enabled: isHotkeyEnabled },
  });

  return (
    <>
      <IconButton
        {...rest}
        label={
          isHotkeyEnabled
            ? translate("dags:runAndTaskActions.clear.buttonTooltip")
            : translate("dags:runAndTaskActions.clear.button", { type: translate("dagRun_one") })
        }
        onClick={onOpen}
      >
        <CgRedo />
      </IconButton>
      {open ? <ClearRunDialog dagRun={dagRun} onClose={onClose} open={open} /> : undefined}
    </>
  );
};
