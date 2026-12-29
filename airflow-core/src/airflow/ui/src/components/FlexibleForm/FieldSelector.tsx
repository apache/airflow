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
import { useContext, useEffect } from "react";

import { TriggerObjectInput } from "src/context/TriggerObjectInput";
import type { ParamSchema, ParamSpec } from "src/queries/useDagParams";
import { paramPlaceholder, useParamStore } from "src/queries/useParamStore";

import type { FlexibleFormElementProps } from ".";
import { FieldAdvancedArray } from "./FieldAdvancedArray";
import { FieldArray } from "./FieldArray";
import { FieldBool } from "./FieldBool";
import { FieldDateTime } from "./FieldDateTime";
import { FieldDropdown } from "./FieldDropdown";
import { FieldDuration } from "./FieldDuration";
import { FieldMultiSelect } from "./FieldMultiSelect";
import { FieldMultiType } from "./FieldMultiType";
import { FieldMultilineText } from "./FieldMultilineText";
import { FieldNumber } from "./FieldNumber";
import { FieldObject } from "./FieldObject";
import { FieldPassword } from "./FieldPassword";
import { FieldString } from "./FieldString";
import { useSensitiveFields } from "./SensitiveFieldsContext";
import { TriggerObjectField } from "./TriggerObjectField";

const inferType = (param: ParamSpec) => {
  if (param.schema.type) {
    // If there are multiple types, we assume that the first one is the correct one that is not "null".
    // "null" is only used to signal the value is optional.
    return Array.isArray(param.schema.type)
      ? (param.schema.type.find((type) => type !== "null") ?? "string")
      : param.schema.type;
  }

  // If the type is not defined, we infer it from the value.
  if (Array.isArray(param.value)) {
    return "array";
  }

  // Missing value, return 'null' as typeof(null) = 'dict'
  return param.value === null ? "null" : typeof param.value;
};

const simpleArrayItemTypes: Array<unknown> = ["string", "number", "integer", "boolean"];

const isFieldArray = (fieldType: string, fieldSchema: ParamSchema) =>
  fieldType === "array" &&
  (fieldSchema.items?.type === undefined || simpleArrayItemTypes.includes(fieldSchema.items.type));

const isFieldAdvancedArray = (fieldType: string, fieldSchema: ParamSchema) =>
  fieldType === "array" && !isFieldArray(fieldType, fieldSchema);

const isFieldBool = (fieldType: string) => fieldType === "boolean";

const isFieldDate = (fieldType: string, fieldSchema: ParamSchema) =>
  fieldType === "string" && fieldSchema.format === "date";

const isFieldDateTime = (fieldType: string, fieldSchema: ParamSchema) =>
  fieldType === "string" && fieldSchema.format === "date-time";

const isFieldDuration = (fieldType: string, fieldSchema: ParamSchema) =>
  fieldType === "string" && fieldSchema.format === "duration";

const enumTypes = ["null", "string", "number", "integer", "object"];

const isFieldDropdown = (fieldType: string, fieldSchema: ParamSchema) =>
  enumTypes.includes(fieldType) && (Array.isArray(fieldSchema.enum) || fieldSchema.depends_on !== undefined);

const isFieldMultilineText = (fieldType: string, fieldSchema: ParamSchema) =>
  fieldType === "string" && fieldSchema.format === "multiline";

const isFieldMultiSelect = (fieldType: string, fieldSchema: ParamSchema) =>
  fieldType === "array" && (Array.isArray(fieldSchema.examples) || Array.isArray(fieldSchema.enum));

const isFieldNumber = (fieldType: string) => {
  const numberTypes = ["integer", "number"];

  return numberTypes.includes(fieldType);
};

const isFieldObject = (fieldType: string) => fieldType === "object";

const isFieldPassword = (fieldType: string, fieldSchema: ParamSchema, isSensitive = false) =>
  (fieldType === "string" && fieldSchema.format === "password") ||
  // `null` is the inferred type of a free-form key with no value yet, which is exactly where a
  // secret is about to be typed in plain sight.
  (isSensitive && (fieldType === "string" || fieldType === "null"));

const isFieldMultiType = (fieldSchema: ParamSchema) =>
  Array.isArray(fieldSchema.type) &&
  fieldSchema.type.filter((type) => type !== "null").length > 1 &&
  !Array.isArray(fieldSchema.enum) &&
  !Array.isArray(fieldSchema.examples);

const isFieldTime = (fieldType: string, fieldSchema: ParamSchema) =>
  fieldType === "string" && fieldSchema.format === "time";

export const FieldSelector = ({ name, namespace = "default", onUpdate }: FlexibleFormElementProps) => {
  const triggerInput = useContext(TriggerObjectInput);
  // FUTURE: Add support for other types as described in AIP-68 via Plugins
  const { initialParamDict, paramsDict } = useParamStore(namespace);
  // The server decides: it holds the secrets masker rules, and asking per field name keeps them
  // from being reimplemented here. Outside a SensitiveFieldsProvider nothing is masked.
  const sensitiveFields = useSensitiveFields();
  const isSensitive = sensitiveFields?.isSensitive(name) ?? false;

  useEffect(() => {
    sensitiveFields?.register(name);
  }, [name, sensitiveFields]);

  // Use current paramsDict (which has actual values) for type inference, fall back to initialParamDict for schema
  const currentParam = paramsDict[name];
  const initialParam = initialParamDict[name] ?? paramPlaceholder;

  // Create a param object that combines the schema from initialParamDict with the value from paramsDict
  const param: ParamSpec = {
    ...initialParam,
    value: currentParam?.value ?? initialParam.value,
  };

  // Check for multiple non-null types before inferring a single type —
  // inferType picks only the first, discarding the others.
  if (isFieldMultiType(param.schema)) {
    return <FieldMultiType name={name} namespace={namespace} onUpdate={onUpdate} />;
  }

  const fieldType = inferType(param);

  if (isFieldBool(fieldType)) {
    return <FieldBool name={name} namespace={namespace} onUpdate={onUpdate} />;
  } else if (isFieldDateTime(fieldType, param.schema)) {
    return <FieldDateTime name={name} namespace={namespace} onUpdate={onUpdate} type="datetime-local" />;
  } else if (isFieldDate(fieldType, param.schema)) {
    return <FieldDateTime name={name} namespace={namespace} onUpdate={onUpdate} type="date" />;
  } else if (isFieldTime(fieldType, param.schema)) {
    return <FieldDateTime name={name} namespace={namespace} onUpdate={onUpdate} type="time" />;
  } else if (isFieldDropdown(fieldType, param.schema)) {
    return <FieldDropdown name={name} namespace={namespace} onUpdate={onUpdate} />;
  } else if (isFieldMultiSelect(fieldType, param.schema)) {
    return <FieldMultiSelect name={name} namespace={namespace} onUpdate={onUpdate} />;
  } else if (isFieldArray(fieldType, param.schema)) {
    return <FieldArray name={name} namespace={namespace} onUpdate={onUpdate} />;
  } else if (isFieldAdvancedArray(fieldType, param.schema)) {
    return <FieldAdvancedArray name={name} namespace={namespace} onUpdate={onUpdate} />;
  } else if (isFieldObject(fieldType)) {
    if (triggerInput !== undefined) {
      return (
        <TriggerObjectField input={triggerInput} name={name} namespace={namespace} onUpdate={onUpdate} />
      );
    }

    return <FieldObject name={name} namespace={namespace} onUpdate={onUpdate} />;
  } else if (isFieldNumber(fieldType)) {
    return <FieldNumber name={name} namespace={namespace} onUpdate={onUpdate} />;
  } else if (isFieldDuration(fieldType, param.schema)) {
    return <FieldDuration name={name} namespace={namespace} onUpdate={onUpdate} />;
  } else if (isFieldMultilineText(fieldType, param.schema)) {
    return <FieldMultilineText name={name} namespace={namespace} onUpdate={onUpdate} />;
  } else if (isFieldPassword(fieldType, param.schema, isSensitive)) {
    return <FieldPassword name={name} namespace={namespace} onUpdate={onUpdate} />;
  } else {
    return <FieldString name={name} namespace={namespace} onUpdate={onUpdate} />;
  }
};
