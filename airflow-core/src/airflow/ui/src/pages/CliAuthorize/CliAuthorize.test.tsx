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
import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type * as OpenapiQueries from "openapi/queries";

import { BaseWrapper } from "src/utils/Wrapper";

import { CliAuthorize } from "./CliAuthorize";

const authorize = vi.hoisted(() => vi.fn());

type CurrentUser = { data: { id: string; teams: null; username: string } | undefined };

const currentUser = vi.hoisted((): CurrentUser => ({
  data: { id: "jdoe", teams: null, username: "jdoe" },
}));

vi.mock("openapi/queries", async (importOriginal) => ({
  ...(await importOriginal<typeof OpenapiQueries>()),
  useAuthLinksServiceAuthorizeCli: ({ onSuccess }: { onSuccess: (data: { code: string }) => void }) => ({
    error: undefined,
    isPending: false,
    mutate: (variables: unknown) => {
      authorize(variables);
      onSuccess({ code: "one-time-code" });
    },
  }),
  useAuthLinksServiceGetCurrentUserInfo: () => currentUser,
}));

vi.mock("react-i18next", () => ({
  useTranslation: () => ({
    i18n: { language: "en" },
    // eslint-disable-next-line id-length
    t: (key: string, options?: { username?: string }) =>
      options?.username === undefined ? key : `${key} ${options.username}`,
  }),
}));

// Test vector from RFC 7636, appendix B.
const CHALLENGE = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
const REDIRECT_URI = "http://127.0.0.1:53682/callback";
const buildLink = (redirectUri: string, overrides: Record<string, string> = {}) =>
  `/cli/authorize?${new URLSearchParams({
    code_challenge: CHALLENGE,
    code_challenge_method: "S256",
    redirect_uri: redirectUri,
    state: "abc123",
    ...overrides,
  }).toString()}`;
const VALID_LINK = buildLink(REDIRECT_URI);

const renderAt = (link: string) =>
  render(
    <MemoryRouter initialEntries={[link]}>
      <CliAuthorize />
    </MemoryRouter>,
    { wrapper: BaseWrapper },
  );

describe("CliAuthorize", () => {
  const replace = vi.fn();

  beforeEach(() => {
    vi.spyOn(globalThis.location, "replace").mockImplementation(replace);
  });

  afterEach(() => {
    currentUser.data = { id: "jdoe", teams: null, username: "jdoe" };
    authorize.mockClear();
    replace.mockClear();
  });

  it("shows who is being authorized", () => {
    renderAt(VALID_LINK);

    expect(screen.getByText("cliLogin.description jdoe")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "cliLogin.approve" })).toBeEnabled();
    expect(screen.getByRole("button", { name: "cliLogin.deny" })).toBeInTheDocument();
  });

  it("asks for a code on approval and hands it to the client's loopback callback", () => {
    renderAt(VALID_LINK);

    fireEvent.click(screen.getByRole("button", { name: "cliLogin.approve" }));

    expect(authorize).toHaveBeenCalledWith({
      requestBody: { code_challenge: CHALLENGE, code_challenge_method: "S256", redirect_uri: REDIRECT_URI },
    });
    expect(replace).toHaveBeenCalledWith(`${REDIRECT_URI}?code=one-time-code&state=abc123`);
    expect(screen.getByText("cliLogin.redirecting")).toBeInTheDocument();
  });

  it("accepts the IPv6 loopback callback", () => {
    renderAt(buildLink("http://[::1]:53682/callback"));

    fireEvent.click(screen.getByRole("button", { name: "cliLogin.approve" }));

    expect(replace).toHaveBeenCalledWith("http://[::1]:53682/callback?code=one-time-code&state=abc123");
  });

  it("tells the client about a denial without asking for a code", () => {
    renderAt(VALID_LINK);

    fireEvent.click(screen.getByRole("button", { name: "cliLogin.deny" }));

    expect(authorize).not.toHaveBeenCalled();
    expect(replace).toHaveBeenCalledWith(`${REDIRECT_URI}?error=access_denied&state=abc123`);
  });

  it("keeps the approve button disabled until it knows who is signed in", () => {
    currentUser.data = undefined;

    renderAt(VALID_LINK);

    expect(screen.getByRole("button", { name: "cliLogin.approve" })).toBeDisabled();
  });

  it.each([
    ["a callback that is not on loopback", buildLink("http://airflow.example.com:53682/callback")],
    ["a callback over https", buildLink("https://127.0.0.1:53682/callback")],
    ["a callback on another path", buildLink("http://127.0.0.1:53682/steal")],
    ["a callback without a port", buildLink("http://127.0.0.1/callback")],
    ["no state", buildLink(REDIRECT_URI, { state: "" })],
    ["a malformed challenge", buildLink(REDIRECT_URI, { code_challenge: "short" })],
    ["the plain challenge method", buildLink(REDIRECT_URI, { code_challenge_method: "plain" })],
  ])("refuses a link with %s", (_description, link) => {
    renderAt(link);

    expect(screen.getByText("cliLogin.invalidLink")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "cliLogin.approve" })).not.toBeInTheDocument();
  });

  it("offers no buttons when shown inside a frame", () => {
    vi.spyOn(globalThis, "top", "get").mockReturnValue({} as Window);

    renderAt(VALID_LINK);

    expect(screen.getByText("cliLogin.framed")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "cliLogin.approve" })).not.toBeInTheDocument();
  });
});
