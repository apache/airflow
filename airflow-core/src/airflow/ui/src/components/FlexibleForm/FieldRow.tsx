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

import { Field, Stack } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";

import ReactMarkdown from "src/components/ReactMarkdown";

import { paramPlaceholder, useParamStore } from "src/queries/useParamStore";

import type { FlexibleFormElementProps } from ".";
import { FieldSelector } from "./FieldSelector";
import { isRequired } from "./isParamRequired";

/** Render a normal form row with a field that is auto-selected */
export const FieldRow = ({
  name,
  namespace = "default",
  onUpdate: rowOnUpdate,
}: FlexibleFormElementProps) => {
  const { t: translate } = useTranslation("components");
  const { paramsDict } = useParamStore(namespace);
  const param = paramsDict[name] ?? paramPlaceholder;
  const [updateError, setUpdateError] = useState<unknown>();
  const required = isRequired(param);
  // The store can clear a value without a call to onUpdate, for example when a parent param changes.
  // The fields write param.value in place, so do not compare it in one expression with isRequired(param):
  // the React Compiler caches that result until param is a new object.
  const isMissing = required && param.value === null;
  const isValid = updateError === undefined && !isMissing;
  const error =
    isMissing && updateError === undefined ? translate("flexibleForm.validationErrorRequired") : updateError;

  const onUpdate = (value?: string, _error?: unknown) => {
    if (_error) {
      setUpdateError(_error);
      rowOnUpdate(undefined, _error);
    } else if (required && (!value || value === "")) {
      setUpdateError(translate("flexibleForm.validationErrorRequired"));
      rowOnUpdate(undefined, translate("flexibleForm.validationErrorRequired"));
    } else {
      setUpdateError(undefined);
      rowOnUpdate();
    }
  };

  return (
    <Field.Root invalid={!isValid} orientation="horizontal" required={required}>
      <Stack minWidth={0} style={{ flexBasis: "30%" }}>
        <Field.Label fontSize="md" wordBreak="break-word">
          {param.schema.title ?? name} <Field.RequiredIndicator />
        </Field.Label>
      </Stack>
      <Stack css={{ flexBasis: "70%" }}>
        <FieldSelector name={name} namespace={namespace} onUpdate={onUpdate} />
        {param.description === null ? (
          param.schema.description_md === undefined ? undefined : (
            <Field.HelperText>
              <ReactMarkdown>{param.schema.description_md}</ReactMarkdown>
            </Field.HelperText>
          )
        ) : (
          <Field.HelperText>{param.description}</Field.HelperText>
        )}
        {isValid ? undefined : <Field.ErrorText>{String(error)}</Field.ErrorText>}
      </Stack>
    </Field.Root>
  );
};
