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

import { useTranslation } from "react-i18next";
import { FiEdit } from "react-icons/fi";

import type { VariableResponse } from "openapi/requests/types.gen";

import { IconButton, Modal } from "src/system-components";

import { useEditVariable } from "src/queries/useEditVariable";

import type { VariableBody } from "./VariableForm";
import VariableForm from "./VariableForm";

type Props = {
  readonly disabled: boolean;
  readonly variable: VariableResponse;
};

const formatValue = (value: string): string => {
  try {
    const { rawJSON } = JSON as typeof JSON & { rawJSON?: (text: string) => unknown };
    const parsed: unknown = JSON.parse(value, (_key, item: unknown, context?: { source: string }) => {
      if (typeof item !== "number") {
        return item;
      }
      if (!context || !rawJSON) {
        throw new Error("Cannot preserve JSON numbers");
      }

      return rawJSON(context.source);
    });

    return JSON.stringify(parsed, undefined, 2);
  } catch {
    return value;
  }
};

const EditVariableButton = ({ disabled, variable }: Props) => {
  const { t: translate } = useTranslation("admin");
  // Compare edits with the values the form opened with, even if the list refetches.
  const [editingVariable, setEditingVariable] = useState<VariableResponse>();
  const { description, key, team_name: teamName, value } = editingVariable ?? variable;
  const onClose = () => setEditingVariable(undefined);

  const initialVariableValue: VariableBody = {
    description: description ?? "",
    key,
    team_name: teamName ?? "",
    value: formatValue(value ?? ""),
  };
  const { editVariable, error, isPending, setError } = useEditVariable(initialVariableValue, {
    onSuccessConfirm: onClose,
  });

  const handleClose = () => {
    setError(undefined);
    onClose();
  };

  return (
    <>
      <IconButton
        disabled={disabled}
        label={translate("variables.edit")}
        onClick={() => setEditingVariable(variable)}
      >
        <FiEdit />
      </IconButton>

      <Modal
        onOpenChange={handleClose}
        open={editingVariable !== undefined}
        title={translate("variables.edit")}
      >
        <VariableForm
          error={error}
          initialVariable={initialVariableValue}
          isPending={isPending}
          manageMutate={editVariable}
          setError={setError}
        />
      </Modal>
    </>
  );
};

export default EditVariableButton;
