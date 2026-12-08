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
import { useEffect, useState } from "react";

import { Icon, Spinner, Text, VStack } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { GoAlertFill } from "react-icons/go";

import { Button } from "flo";

import type { ClearTaskInstancesBody } from "openapi/requests/types.gen";

import { Dialog } from "src/system-components";

import { ErrorAlert } from "src/components/ErrorAlert";

import { useClearTaskInstancesDryRun } from "src/queries/useClearTaskInstancesDryRun";
import { useDurationFormat } from "src/utils";

type Props = {
  readonly dryRun?: {
    dagId: string;
    requestBody: ClearTaskInstancesBody;
  };
  readonly onClose: () => void;
  readonly onConfirm?: () => void;
  readonly open: boolean;
  readonly preventRunningTask: boolean;
};

const ClearTaskInstanceConfirmationDialog = ({
  dryRun,
  onClose,
  onConfirm,
  open,
  preventRunningTask,
}: Props) => {
  const { t: translate } = useTranslation();
  const { formatRelative } = useDurationFormat();
  const { data, error, isFetching } = useClearTaskInstancesDryRun({
    dagId: dryRun?.dagId ?? "",
    options: {
      enabled: open && Boolean(dryRun),
      gcTime: 0,
      refetchOnMount: "always",
      refetchOnWindowFocus: false,
      staleTime: 0,
    },
    requestBody: dryRun?.requestBody ?? {},
  });

  const [isReady, setIsReady] = useState(false);

  const taskInstances = data?.task_instances ?? [];
  const [firstInstance] = taskInstances;
  const taskCurrentState = firstInstance?.state;

  useEffect(() => {
    if (!isFetching && !Boolean(error) && open && data) {
      const isInTriggeringState = taskCurrentState === "queued" || taskCurrentState === "scheduled";

      if (!preventRunningTask || !isInTriggeringState) {
        onConfirm?.();
        onClose();
      } else {
        setIsReady(true);
      }
    }
  }, [isFetching, error, data, open, taskCurrentState, preventRunningTask, onConfirm, onClose]);

  // This dialog opens as the clear dialog closes beneath it, and that close would dismiss it
  // twice over: removing a dialog layer dismisses the layers stacked above it, and the clear
  // dialog hands focus back to its trigger outside this one. Either drops the clear before
  // the dry run settles. Outside clicks and Escape still close it.
  return (
    <Dialog.Root
      lazyMount
      onFocusOutside={(event) => event.preventDefault()}
      onOpenChange={onClose}
      onRequestDismiss={(event) => event.preventDefault()}
      open={open}
    >
      <Dialog.Content backdrop>
        {isFetching ? (
          <VStack align="center" gap={3} justify="center" py={8}>
            <Spinner size="lg" />
            <Text color="fg.solid" fontSize="md">
              {translate("common:task.documentation")}
            </Text>
          </VStack>
        ) : Boolean(error) ? (
          <>
            <Dialog.Header>
              <Dialog.Title>{translate("dags:runAndTaskActions.confirmationDialog.title")}</Dialog.Title>
            </Dialog.Header>
            <Dialog.Body>
              <ErrorAlert error={error} />
            </Dialog.Body>
            <Dialog.Footer>
              <Button onClick={onClose}>{translate("common:modal.cancel")}</Button>
            </Dialog.Footer>
          </>
        ) : isReady ? (
          <>
            <Dialog.Header>
              <VStack align="start" gap={4}>
                <Dialog.Title>
                  <Icon color="tomato" pr="2" size="lg">
                    <GoAlertFill />
                  </Icon>
                  {translate("dags:runAndTaskActions.confirmationDialog.title")}
                </Dialog.Title>
                <Dialog.Description>
                  {taskInstances.length > 0 && (
                    <>
                      {translate("dags:runAndTaskActions.confirmationDialog.description", {
                        state: taskCurrentState,
                        time:
                          firstInstance?.start_date !== null && firstInstance?.start_date !== undefined
                            ? formatRelative(firstInstance.start_date)
                            : undefined,
                        user:
                          (firstInstance?.unixname?.trim().length ?? 0) > 0
                            ? firstInstance?.unixname
                            : "unknown user",
                      })}
                    </>
                  )}
                </Dialog.Description>
              </VStack>
            </Dialog.Header>
            <Dialog.Footer>
              <Button onClick={onClose}>{translate("common:modal.confirm")}</Button>
            </Dialog.Footer>
          </>
        ) : null}
      </Dialog.Content>
    </Dialog.Root>
  );
};

export default ClearTaskInstanceConfirmationDialog;
