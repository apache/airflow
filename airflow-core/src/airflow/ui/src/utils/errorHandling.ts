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
import type { ApiError } from "openapi-gen/requests/core/ApiError";
import type { HTTPExceptionResponse, HTTPValidationError } from "openapi-gen/requests/types.gen";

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

type ApiErrorWithBody = {
  body?: HTTPExceptionResponse | HTTPValidationError;
} & Partial<ApiError>;

/** The error's own detail, however the API phrased it: a string, validation entries, or a mapping. */
export const getApiErrorDetail = (error: unknown): Array<string> | string | undefined => {
  const details = (error as ApiErrorWithBody | undefined)?.body?.detail;

  if (details === undefined) {
    return undefined;
  }

  if (typeof details === "string") {
    return details;
  }

  return Array.isArray(details)
    ? details.map((detail) => `${detail.loc.join(".")} ${detail.msg}`)
    : Object.keys(details).map((key) => `${key}: ${(details as Record<string, string>)[key]}`);
};

/**
 * Safely extracts the error message from an error object. Prefers the API's own detail, such as
 * why a 409 refused the action, over the bare HTTP status text in `message`.
 */
const getErrorMessage = (error: unknown): string => {
  const detail = getApiErrorDetail(error);

  if (detail !== undefined) {
    return Array.isArray(detail) ? detail.join(", ") : detail;
  }

  if (typeof error !== "object" || error === null) {
    return String(error);
  }

  const errorObj = error as ErrorWithStatus;

  return errorObj.message ?? "An error occurred";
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

  const message = getErrorMessage(error);
  const title =
    options.params === undefined ? translate(options.titleKey) : translate(options.titleKey, options.params);

  toaster.create({
    description: message,
    title,
    type: "error",
  });
};
