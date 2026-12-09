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
import { Text, Textarea } from "@chakra-ui/react";
import type { TFunction } from "i18next";
import { useTranslation } from "react-i18next";
import { useLocalStorage } from "usehooks-ts";
import { parseDocument, stringify } from "yaml";

import { ButtonGroupToggle } from "src/system-components";

import { JsonEditor } from "src/components/JsonEditor";

import { triggerObjectFormatKey } from "src/constants/localStorage";
import type { TriggerObjectInputState } from "src/context/TriggerObjectInput";
import type { ParamValue } from "src/queries/useDagParams";
import { paramPlaceholder, useParamStore } from "src/queries/useParamStore";

import type { FlexibleFormElementProps } from ".";

const parseYamlObject = (text: string, translate: TFunction<"components">): ParamValue => {
  const document = parseDocument(text, { stringKeys: true });
  const problem = document.errors[0] ?? document.warnings[0];

  if (problem) {
    throw problem;
  }
  const value = document.toJS({
    reviver: (_key, entry: unknown) => {
      if (typeof entry === "number" && !Number.isFinite(entry)) {
        throw new TypeError(translate("flexibleForm.validationErrorYamlNumber"));
      }

      return entry;
    },
  }) as ParamValue;

  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(translate("flexibleForm.validationErrorYamlObject"));
  }

  return value;
};

export const TriggerObjectField = ({
  input,
  name,
  namespace,
  onUpdate,
}: { readonly input: TriggerObjectInputState } & FlexibleFormElementProps) => {
  const { t: translate } = useTranslation("components");
  const [preferredFormat, setFormat, removeFormat] = useLocalStorage<"json" | "yaml">(
    triggerObjectFormatKey(input.dagId, name),
    "json",
  );
  const { disabled, paramsDict, setParamsDict } = useParamStore(namespace);
  const param = paramsDict[name] ?? paramPlaceholder;
  const draft = input.drafts.get(name);
  const currentDraft = draft?.param === param ? draft : undefined;

  const format = currentDraft?.format ?? preferredFormat;

  const handleChange = (text: string, inputFormat = format) => {
    let value: ParamValue = null;

    try {
      if (text !== "") {
        value = inputFormat === "yaml" ? parseYamlObject(text, translate) : (JSON.parse(text) as ParamValue);
      }
    } catch (error) {
      input.setDraft(name, {
        error: error instanceof Error ? error.message : String(error),
        format: inputFormat,
        param,
        text,
      });

      return;
    }

    // Keep the identity of the committed parameter when only the spelling or whitespace changes.
    let committedParam = param;

    if (JSON.stringify(value) !== JSON.stringify(param.value)) {
      committedParam = { ...param, value };
      setParamsDict({ ...paramsDict, [name]: committedParam });
    }
    input.setDraft(name, { format: inputFormat, param: committedParam, text });
    onUpdate(text);
  };

  return (
    <>
      <ButtonGroupToggle<"json" | "yaml">
        aria-label={translate("flexibleForm.objectInputFormat", { name: param.schema.title ?? name })}
        as="fieldset"
        onChange={(nextFormat) => {
          if (nextFormat === "json") {
            removeFormat();
          } else {
            setFormat(nextFormat);
          }
          if (nextFormat === format) {
            return;
          }
          if (currentDraft?.error === undefined) {
            input.setDraft(name);
          } else {
            handleChange(currentDraft.text, nextFormat);
          }
        }}
        options={[
          { disabled, label: "JSON", value: "json" },
          { disabled, label: "YAML", value: "yaml" },
        ]}
        size="xs"
        value={format}
      />
      {format === "yaml" ? (
        <Textarea
          aria-describedby={currentDraft?.error === undefined ? undefined : `element_${name}_parse_error`}
          aria-invalid={currentDraft?.error !== undefined}
          aria-label={param.schema.title ?? name}
          disabled={disabled}
          fontFamily="mono"
          id={`element_${name}`}
          onChange={(event) => handleChange(event.target.value)}
          rows={7}
          spellCheck={false}
          value={currentDraft?.text ?? stringify(param.value ?? {})}
        />
      ) : (
        <JsonEditor
          editable={!disabled}
          id={`element_${name}`}
          onChange={handleChange}
          value={currentDraft?.text ?? JSON.stringify(param.value ?? {}, undefined, 2)}
        />
      )}
      {currentDraft?.error === undefined ? undefined : (
        <Text color="fg.error" fontSize="sm" id={`element_${name}_parse_error`} role="alert">
          {currentDraft.error}
        </Text>
      )}
    </>
  );
};
