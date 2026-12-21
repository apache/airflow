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
import { useRef } from "react";

import { Box } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { useParams } from "react-router-dom";

import { useAuthLinksServiceGetAuthMenus } from "openapi/queries";

import { ProgressBar } from "src/system-components";

import { useIframeUrlSync } from "src/hooks/useIframeUrlSync";
import { useDocumentTitle } from "src/utils";

import { ErrorPage } from "./Error";

// The following iframe sandbox setting is intentionally less restrictive.
// This is considered safe because the framed content originates from the Auth manager,
// which is part of the deployment of Airflow and trusted as per our security policy.
// https://airflow.apache.org/docs/apache-airflow/stable/security/security_model.html
const SANDBOX = "allow-scripts allow-same-origin allow-forms";

const SecurityIframe = ({
  basePath,
  href,
  title,
}: {
  readonly basePath: string;
  readonly href: string;
  readonly title: string;
}) => {
  const iframeRef = useRef<HTMLIFrameElement>(null);
  const base = new URL(document.baseURI).pathname.replace(/\/$/u, ""); // Remove trailing slash if exists

  const { initialSrc } = useIframeUrlSync({
    basePath,
    enabled: true,
    entrySrc: href,
    iframeRef,
    // The framed auth pages all live under `/auth/`. If navigation escapes it (e.g. a link back into
    // the main app), the hook sends the user home instead of rendering the React app (and its own
    // navigation sidebar, which would produce a duplicate nav bar) inside the iframe.
    isAllowedPath: (pathname) => pathname.startsWith(`${base}/auth/`),
  });

  return (
    <iframe
      ref={iframeRef}
      sandbox={SANDBOX}
      src={initialSrc}
      style={{ height: "100%", width: "100%" }}
      title={title}
    />
  );
};

export const Security = () => {
  const { page } = useParams();
  const { t: translate } = useTranslation();

  useDocumentTitle(translate("nav.security"));

  const { data: authLinks, isLoading } = useAuthLinksServiceGetAuthMenus();

  const link = authLinks?.extra_menu_items.find(
    (menuItem) => menuItem.text.toLowerCase().replace(" ", "-") === page,
  );

  if (!link) {
    if (isLoading) {
      return (
        <Box flexGrow={1}>
          <ProgressBar />
        </Box>
      );
    }

    return <ErrorPage />;
  }

  return (
    <Box flexGrow={1} m={-3}>
      <SecurityIframe basePath={`/security/${page ?? ""}`} href={link.href} key={page} title={link.text} />
    </Box>
  );
};
