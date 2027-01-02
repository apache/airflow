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

import { Button, Flex, useDisclosure } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { CgRedo } from "react-icons/cg";

import type { DAGRunResponse } from "openapi/requests/types.gen";

import { Checkbox, Modal, SegmentedControl } from "src/system-components";

import { ActionAccordion } from "src/components/ActionAccordion";
import { ActionErrors } from "src/components/ActionErrors";

import { useClearKeepTaskStateDefault } from "src/hooks/useUserSettings";
import { useBulkClearDagRuns } from "src/queries/useBulkClearDagRuns";
import { useBulkClearDagRunsDryRun } from "src/queries/useBulkClearDagRunsDryRun";

type Props = {
  readonly deselectKeys: (keys: Array<string>) => void;
  readonly selectedDagRuns: Array<DAGRunResponse>;
};

const BulkClearDagRunsButton = ({ deselectKeys, selectedDagRuns }: Props) => {
  const { t: translate } = useTranslation(["common", "dags"]);
  const { onClose, onOpen, open } = useDisclosure();
  const [selectedOptions, setSelectedOptions] = useState<Array<string>>(["existingTasks"]);
  const [note, setNote] = useState<string | null>(null);
  const [keepTaskStateDefault] = useClearKeepTaskStateDefault();
  const [keepTaskState, setKeepTaskState] = useState(keepTaskStateDefault);
  const [includeDependentDags, setIncludeDependentDags] = useState(true);
  const { bulkClear, error, isPending } = useBulkClearDagRuns({
    deselectKeys,
    onSuccessConfirm: onClose,
  });

  const handleClose = () => {
    setNote(null);
    setIncludeDependentDags(true);
    onClose();
  };

  const onlyFailed = selectedOptions.includes("onlyFailed");
  const onlyNew = selectedOptions.includes("newTasks");
  const clearsDependentDags = !onlyNew && includeDependentDags;

  const { data: affectedTasks, isFetching } = useBulkClearDagRunsDryRun(open, selectedDagRuns, {
    includeDependentDags: clearsDependentDags,
    onlyFailed,
    onlyNew,
  });

  return (
    <>
      <Button
        onClick={() => {
          setKeepTaskState(keepTaskStateDefault);
          setIncludeDependentDags(true);
          onOpen();
        }}
        size="sm"
        variant="outline"
      >
        <CgRedo />
        {translate("dags:runAndTaskActions.clear.button", { type: translate("dagRun_other") })}
      </Button>

      <Modal
        footerActions={
          <Button
            disabled={affectedTasks.total_entries === 0}
            loading={isPending || isFetching}
            onClick={() => {
              bulkClear(selectedDagRuns, {
                includeDependentDags: clearsDependentDags,
                keepTaskState: keepTaskState && !onlyNew,
                note,
                onlyFailed,
                onlyNew,
              });
            }}
          >
            <CgRedo />
            {translate("modal.confirm")}
          </Button>
        }
        footerOptions={
          onlyNew ? undefined : (
            <>
              <Checkbox
                checked={keepTaskState}
                onCheckedChange={(event) => setKeepTaskState(Boolean(event.checked))}
              >
                {translate("dags:runAndTaskActions.options.keepTaskState")}
              </Checkbox>
              <Checkbox
                checked={includeDependentDags}
                onCheckedChange={(event) => setIncludeDependentDags(Boolean(event.checked))}
              >
                {translate("dags:runAndTaskActions.options.includeDependentDags")}
              </Checkbox>
            </>
          )
        }
        onOpenChange={handleClose}
        open={open}
        size="xl"
        title={translate("dags:runAndTaskActions.clear.title", { type: translate("dagRun_other") })}
      >
        <Flex justifyContent="center" mb={4}>
          <SegmentedControl
            defaultValues={["existingTasks"]}
            onChange={setSelectedOptions}
            options={[
              {
                label: translate("dags:runAndTaskActions.options.existingTasks"),
                value: "existingTasks",
              },
              {
                label: translate("dags:runAndTaskActions.options.onlyFailed"),
                value: "onlyFailed",
              },
              {
                label: translate("dags:runAndTaskActions.options.queueNew"),
                value: "newTasks",
              },
            ]}
          />
        </Flex>
        <ActionAccordion affectedTasks={affectedTasks} groupByRunId note={note} setNote={setNote} />
        <ActionErrors error={error} />
      </Modal>
    </>
  );
};

export default BulkClearDagRunsButton;
