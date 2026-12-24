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
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useTranslation } from "react-i18next";
import { FiTrash2 } from "react-icons/fi";

import { useGetXcomEntriesKey } from "openapi/queries";
import { deleteXcomEntry, type Options } from "openapi/requests/sdk.gen";
import type { DeleteXcomEntryData, XComResponse } from "openapi/requests/types.gen";

import { IconButton, toaster } from "src/system-components";

import DeleteDialog from "src/components/DeleteDialog";

type DeleteXComButtonProps = {
  readonly xcom: XComResponse;
};

const DeleteXComButton = ({ xcom }: DeleteXComButtonProps) => {
  const { t: translate } = useTranslation("browse");
  const { onClose, onOpen, open } = useDisclosure();
  const queryClient = useQueryClient();

  const { isPending, mutate } = useMutation({
    mutationFn: (deleteData: Options<DeleteXcomEntryData, true>) =>
      deleteXcomEntry({ ...deleteData, throwOnError: true }),
    onError: () => {
      toaster.create({
        description: translate("xcom.delete.error"),
        title: translate("xcom.delete.errorTitle"),
        type: "error",
      });
    },
    onSuccess: async () => {
      await queryClient.invalidateQueries({
        queryKey: [useGetXcomEntriesKey],
      });
      onClose();
      toaster.create({
        description: translate("xcom.delete.success"),
        title: translate("xcom.delete.successTitle"),
        type: "success",
      });
    },
  });

  const handleDelete = () => {
    mutate({
      path: { dag_id: xcom.dag_id, dag_run_id: xcom.run_id, task_id: xcom.task_id, xcom_key: xcom.key },
      query: { map_index: xcom.map_index, region_id: xcom.region_id, region_index: xcom.region_index },
    });
  };

  return (
    <>
      <IconButton colorPalette="danger" label={translate("xcom.delete.title")} onClick={onOpen}>
        <FiTrash2 />
      </IconButton>

      <DeleteDialog
        isDeleting={isPending}
        onClose={onClose}
        onDelete={handleDelete}
        open={open}
        resourceName={xcom.key}
        title={translate("xcom.delete.title")}
        warningText={translate("xcom.delete.warning")}
      />
    </>
  );
};

export default DeleteXComButton;
