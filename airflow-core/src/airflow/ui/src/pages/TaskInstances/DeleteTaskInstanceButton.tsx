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
import { FiTrash2 } from "react-icons/fi";

import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { IconButton } from "src/system-components";

import DeleteDialog from "src/components/DeleteDialog";

import { useDeleteTaskInstance } from "src/queries/useDeleteTaskInstance";

type DeleteTaskInstanceButtonProps = {
  readonly taskInstance: TaskInstanceResponse;
};

const DeleteTaskInstanceButton = ({ taskInstance }: DeleteTaskInstanceButtonProps) => {
  const { onClose, onOpen, open } = useDisclosure();
  const { t: translate } = useTranslation();

  const { isPending, mutate: deleteTaskInstance } = useDeleteTaskInstance({
    dagId: taskInstance.dag_id,
    dagRunId: taskInstance.dag_run_id,
    mapIndex: taskInstance.map_index,
    onSuccessConfirm: () => {
      onClose();
    },
    taskId: taskInstance.task_id,
  });

  return (
    <>
      <IconButton
        colorPalette="danger"
        label={translate("dags:runAndTaskActions.delete.button", {
          type: translate("taskInstance_one"),
        })}
        onClick={onOpen}
      >
        <FiTrash2 />
      </IconButton>

      <DeleteDialog
        isDeleting={isPending}
        onClose={onClose}
        onDelete={() => {
          deleteTaskInstance({
            path: {
              dag_id: taskInstance.dag_id,
              dag_run_id: taskInstance.dag_run_id,
              task_id: taskInstance.task_id,
            },
            query: {
              map_index: taskInstance.map_index,
              ...(taskInstance.region_id === undefined
                ? {}
                : { region_id: taskInstance.region_id, region_index: taskInstance.region_index }),
            },
          });
        }}
        open={open}
        resourceName={translate("dags:runAndTaskActions.delete.dialog.resourceName", {
          id: taskInstance.task_id,
          type: translate("taskInstance_one"),
        })}
        title={translate("dags:runAndTaskActions.delete.dialog.title", {
          type: translate("taskInstance_one"),
        })}
        warningText={translate("dags:runAndTaskActions.delete.dialog.warning", {
          type: translate("taskInstance_one"),
        })}
      />
    </>
  );
};

export default DeleteTaskInstanceButton;
