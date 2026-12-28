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
import type { TFunction } from "i18next";

import type { HttpExceptionResponse, ValidationError } from "openapi/requests/types.gen";

import { toaster } from "src/system-components";

/**
 * Type guard to check if an error has a status property
 */
type ErrorWithStatus = {
  message?: string;
  response?: {
    status?: number;
  };
  status?: number;
};

/**
 * Safely extracts the HTTP status code from an error object
 */
export const getErrorStatus = (error: unknown): number | undefined => {
  if (typeof error !== "object" || error === null) {
    return undefined;
  }

  const errorObj = error as ErrorWithStatus;

  return errorObj.status ?? errorObj.response?.status;
};

/**
 * Whether a list inside a Dag detail level should account for this failure itself.
 *
 * A 404 on a list scoped to a run or a task means the level it belongs to is missing, and that
 * level's header already says so — repeating it above the list's own empty state says nothing
 * new. Any other failure is the list's own, and nothing else reports it.
 */
export const shouldListReportError = (error: unknown, isScopedToDagLevel: boolean): boolean =>
  !(isScopedToDagLevel && getErrorStatus(error) === 404);

type ErrorDetailPayload = {
  detail?: Array<Partial<ValidationError> | null> | HttpExceptionResponse["detail"] | null;
};

type ErrorWithBody = {
  body?: ErrorDetailPayload;
  response?: {
    data?: ErrorDetailPayload;
  };
};

/** The error's own detail, however the API phrased it: a string, validation entries, or a mapping. */
export const getApiErrorDetail = (error: unknown): Array<string> | string | undefined => {
  const errorObj = error as ErrorWithBody | undefined;
  const details = errorObj?.body?.detail ?? errorObj?.response?.data?.detail;

  if (typeof details === "string") {
    return details;
  }

  if (typeof details !== "object" || details === null) {
    return undefined;
  }

  if (Array.isArray(details)) {
    const messages: Array<string> = [];

    for (const detail of details) {
      if (detail === null || !Array.isArray(detail.loc) || typeof detail.msg !== "string") {
        return undefined;
      }
      messages.push(`${detail.loc.join(".")} ${detail.msg}`);
    }

    return messages;
  }

  return Object.keys(details).map((key) => `${key}: ${(details as Record<string, string>)[key]}`);
};

/**
 * Safely extracts the error message from an error object
 */
export const getErrorMessage = (error: unknown): string | undefined => {
  if (typeof error !== "object" || error === null) {
    return String(error);
  }

  return (error as ErrorWithStatus).message;
};

/**
 * Creates an error toaster notification with standardized behavior.
 * Skips 403 errors as they are handled by MutationCache.
 *
 * @param error - The error object to process
 * @param options - Configuration options
 * @param options.params - Optional parameters for translation interpolation
 * @param options.titleKey - The translation key for the error title
 * @param translate - The i18next translate function
 */
export const createErrorToaster = (
  error: unknown,
  options: { params?: Record<string, string>; titleKey: string },
  translate: TFunction,
): void => {
  const status = getErrorStatus(error);

  // Skip 403 errors as they are handled by MutationCache
  if (status === 403) {
    return;
  }

  const message = getErrorMessage(error) ?? "An error occurred";
  const title =
    options.params === undefined ? translate(options.titleKey) : translate(options.titleKey, options.params);

  toaster.create({
    description: message,
    title,
    type: "error",
  });
};
