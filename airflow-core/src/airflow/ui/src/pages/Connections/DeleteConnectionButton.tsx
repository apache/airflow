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
import { Code, Text, useDisclosure } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { FiTrash2 } from "react-icons/fi";

import { Button } from "flo";

import { Modal, IconButton } from "src/system-components";

import { useDeleteConnection } from "src/queries/useDeleteConnection";

type Props = {
  readonly connectionId: string;
  readonly disabled: boolean;
};

const DeleteConnectionButton = ({ connectionId, disabled }: Props) => {
  const { t: translate } = useTranslation("admin");
  const { onClose, onOpen, open } = useDisclosure();
  const { isPending, mutate } = useDeleteConnection({
    onSuccessConfirm: onClose,
  });

  return (
    <>
      <IconButton
        colorPalette="danger"
        disabled={disabled}
        label={translate("connections.delete.title")}
        onClick={onOpen}
      >
        <FiTrash2 />
      </IconButton>

      <Modal
        footerActions={
          <Button
            loading={isPending}
            onClick={() => {
              mutate({
                connectionId,
              });
            }}
            variant="destructive"
          >
            <FiTrash2 /> <Text fontWeight="bold">{translate("deleteActions.modal.confirmButton")}</Text>
          </Button>
        }
        onOpenChange={onClose}
        open={open}
        title={translate("connections.delete.deleteConnection", { count: 1 })}
      >
        <Text color="fg" fontSize="md" fontWeight="semibold" mb={4}>
          {translate("connections.delete.firstConfirmMessage_one")}
          <br />
          <Code mb={2} mt={2} p={4}>
            {connectionId}
          </Code>
          <br />
          {translate("deleteActions.modal.secondConfirmMessage")}
          <strong>{translate("deleteActions.modal.thirdConfirmMessage")}</strong>
        </Text>
      </Modal>
    </>
  );
};

export default DeleteConnectionButton;
