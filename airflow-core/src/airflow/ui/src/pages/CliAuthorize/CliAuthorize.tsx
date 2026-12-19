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

import { Box, Button, Container, Heading, HStack, Text, VStack } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { useSearchParams } from "react-router-dom";

import { useAuthLinksServiceAuthorizeCli, useAuthLinksServiceGetCurrentUserInfo } from "openapi/queries";
import type { CliAuthorizeResponse } from "openapi/requests/types.gen";

import { ErrorAlert } from "src/components/ErrorAlert";
import { Logo } from "src/components/Logo";

import { useDocumentTitle } from "src/utils";

// The CLI login contract allows only a loopback callback (RFC 8252); the server checks it again before issuing a code.
const LOOPBACK_CALLBACK = /^http:\/\/(?:127\.0\.0\.1|\[::1\]):\d{1,5}\/callback$/u;
// Unpadded base64url of a SHA-256 digest (RFC 7636 S256).
const CODE_CHALLENGE = /^[\w-]{43}$/u;

type CliLoginRequest = {
  codeChallenge: string;
  redirectUri: string;
  state: string;
};

const parseCliLoginRequest = (params: URLSearchParams): CliLoginRequest | undefined => {
  const redirectUri = params.get("redirect_uri") ?? "";
  const state = params.get("state") ?? "";
  const codeChallenge = params.get("code_challenge") ?? "";
  const method = params.get("code_challenge_method") ?? "S256";

  const isValid =
    LOOPBACK_CALLBACK.test(redirectUri) &&
    state !== "" &&
    CODE_CHALLENGE.test(codeChallenge) &&
    method === "S256";

  return isValid ? { codeChallenge, redirectUri, state } : undefined;
};

// A top-level navigation: Chrome's Local Network Access prompts on fetch() to loopback but not on this.
const buildCallbackUrl = (redirectUri: string, params: Record<string, string>): string =>
  `${redirectUri}?${new URLSearchParams(params).toString()}`;

const Notice = ({ children }: { readonly children: string }) => (
  <Box alignItems="center" display="flex" justifyContent="center" pt={36} px={4}>
    <Container maxW="lg">
      <VStack gap={6} textAlign="center">
        <Logo height="50px" width="50px" />
        <Text fontSize="lg">{children}</Text>
      </VStack>
    </Container>
  </Box>
);

export const CliAuthorize = () => {
  const { t: translate } = useTranslation();
  const [searchParams] = useSearchParams();
  const request = parseCliLoginRequest(searchParams);
  const [isRedirecting, setIsRedirecting] = useState(false);
  const { data: currentUser } = useAuthLinksServiceGetCurrentUserInfo();

  useDocumentTitle(translate("cliLogin.title"));

  const redirect = (url: string) => {
    setIsRedirecting(true);
    globalThis.location.replace(url);
  };

  const {
    error,
    isPending,
    mutate: authorize,
  } = useAuthLinksServiceAuthorizeCli({
    onSuccess: ({ code }: CliAuthorizeResponse) => {
      if (request) {
        redirect(buildCallbackUrl(request.redirectUri, { code, state: request.state }));
      }
    },
  });

  // The server already forbids framing this page by header; keeping the buttons away when framed
  // covers a browser that ignores the header, since a frame could hide a decoy over Approve.
  if (globalThis.self !== globalThis.top) {
    return <Notice>{translate("cliLogin.framed")}</Notice>;
  }

  if (!request) {
    return <Notice>{translate("cliLogin.invalidLink")}</Notice>;
  }

  if (isRedirecting) {
    return <Notice>{translate("cliLogin.redirecting")}</Notice>;
  }

  return (
    <Box alignItems="center" display="flex" justifyContent="center" pt={24} px={4}>
      <Container maxW="lg">
        <VStack gap={6} textAlign="center">
          <Logo height="50px" width="50px" />
          <Heading>{translate("cliLogin.title")}</Heading>
          <Text fontSize="lg">
            {translate("cliLogin.description", { username: currentUser?.username ?? "" })}
          </Text>
          <Text>{translate("cliLogin.onlyApprove")}</Text>
          <ErrorAlert error={error} />
          <HStack gap={4}>
            <Button
              colorPalette="blue"
              disabled={currentUser === undefined}
              loading={isPending}
              onClick={() =>
                authorize({
                  requestBody: {
                    code_challenge: request.codeChallenge,
                    code_challenge_method: "S256",
                    redirect_uri: request.redirectUri,
                  },
                })
              }
              size="lg"
            >
              {translate("cliLogin.approve")}
            </Button>
            <Button
              onClick={() =>
                redirect(
                  buildCallbackUrl(request.redirectUri, { error: "access_denied", state: request.state }),
                )
              }
              size="lg"
              variant="outline"
            >
              {translate("cliLogin.deny")}
            </Button>
          </HStack>
        </VStack>
      </Container>
    </Box>
  );
};
