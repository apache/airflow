# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from functools import partial
from typing import TYPE_CHECKING, Any

import requests
from boto3.s3.transfer import S3Transfer
from botocore import UNSIGNED
from requests import HTTPError

from airflow.providers.amazon.aws.hooks.s3 import S3Hook

if TYPE_CHECKING:
    from botocore.awsrequest import AWSRequest
    from fsspec import AbstractFileSystem


Properties = dict[str, str]

S3_PROXY_URI = "proxy-uri"

log = logging.getLogger(__name__)

schemes = ["s3", "s3a", "s3n"]


class SignError(Exception):
    """Raises when unable to sign a S3 request."""


# The arguments boto3 accepts for uploads and copies, as ``S3Hook(extra_args=...)`` does.
_S3_REQUEST_STORAGE_OPTIONS = frozenset(S3Transfer.ALLOWED_UPLOAD_ARGS) | frozenset(
    S3Transfer.ALLOWED_COPY_ARGS
)


def get_fs(conn_id: str | None, storage_options: dict[str, Any] | None = None) -> AbstractFileSystem:
    """
    Build an ``s3fs`` filesystem from an AWS connection.

    ``storage_options`` are split by what they configure:

    * The upload and copy arguments of boto3 (``S3Transfer.ALLOWED_UPLOAD_ARGS`` and
      ``ALLOWED_COPY_ARGS``: ``ServerSideEncryption``, ``SSEKMSKeyId``, ``ACL``,
      ``StorageClass``, ``ContentType``, ...) are S3 request parameters, the ones
      ``S3Hook(extra_args=...)`` accepts. s3fs sends each of them with every S3 call that
      accepts it, so ``ACL`` is also sent when ``mkdir`` creates a bucket. Any other name
      starting with an uppercase letter raises ``ValueError``.
    * The keys of an ``s3_additional_kwargs`` mapping are passed to s3fs as they are.
    * ``verify`` (``False`` or a CA bundle path) is the TLS verification of the S3 client.
      It defaults to the ``verify`` of the connection.
    * Every other option is a botocore client setting and is merged into the connection's
      ``config_kwargs``, as before.

    A caller that needs per-task options (for example one KMS key per task) gets a
    filesystem of its own by calling this function, rather than changing the store that
    ``ObjectStoragePath`` shares between tasks.
    """
    try:
        from s3fs import S3FileSystem
    except ImportError:
        raise ImportError(
            "Airflow FS S3 protocol requires the s3fs library, but it is not installed as it requires"
            "aiobotocore. Please install the s3 protocol support library by running: "
            "pip install apache-airflow-providers-amazon[s3fs]"
        )

    s3_hook = S3Hook(aws_conn_id=conn_id)
    session = s3_hook.get_session(deferrable=True)
    endpoint_url = s3_hook.conn_config.get_service_endpoint_url(service_name="s3")

    options = dict(storage_options or {})
    s3_additional_kwargs: dict[str, Any] = dict(options.pop("s3_additional_kwargs", None) or {})
    s3_additional_kwargs.update(
        {key: options.pop(key) for key in _S3_REQUEST_STORAGE_OPTIONS & options.keys()}
    )
    # botocore client settings are all snake_case, so these can only be misspelled request parameters.
    if unknown := sorted(key for key in options if key[:1].isupper()):
        raise ValueError(
            f"Storage options {', '.join(unknown)} are not upload or copy arguments of boto3. "
            "Pass any other S3 request parameter in the 's3_additional_kwargs' storage option."
        )
    verify = options.pop("verify", s3_hook.verify)
    client_kwargs: dict[str, Any] = {} if verify is None else {"verify": verify}

    config_kwargs: dict[str, Any] = s3_hook.conn_config.extra_config.get("config_kwargs", {})
    config_kwargs.update(options)

    register_events: dict[str, Callable[[Properties], None]] = {}

    s3_service_config = s3_hook.service_config
    if signer := s3_service_config.get("signer", None):
        log.info("Loading signer %s", signer)
        if singer_func := SIGNERS.get(signer):
            uri = s3_service_config.get("signer_uri", None)
            token = s3_service_config.get("signer_token", None)
            if not uri or not token:
                raise ValueError(f"Signer {signer} requires uri and token")

            properties: Properties = {
                "uri": uri,
                "token": token,
            }
            singer_func_with_properties = partial(singer_func, properties)
            register_events["before-sign.s3"] = singer_func_with_properties

            # Disable the AWS Signer
            config_kwargs["signature_version"] = UNSIGNED
        else:
            raise ValueError(f"Signer not available: {signer}")

    if proxy_uri := s3_service_config.get(S3_PROXY_URI, None):
        config_kwargs["proxies"] = {"http": proxy_uri, "https": proxy_uri}

    anon = False
    if asyncio.run(session.get_credentials()) is None:
        log.info("No credentials found, using anonymous access")
        anon = True

    fs = S3FileSystem(
        session=session,
        config_kwargs=config_kwargs,
        endpoint_url=endpoint_url,
        anon=anon,
        s3_additional_kwargs=s3_additional_kwargs,
        client_kwargs=client_kwargs,
    )

    for event_name, event_function in register_events.items():
        fs.s3.meta.events.register_last(event_name, event_function, unique_id=1925)

    return fs


def s3v4_rest_signer(properties: Properties, request: AWSRequest, **_: Any) -> AWSRequest:
    if "token" not in properties:
        raise SignError("Signer set, but token is not available")

    signer_url = properties["uri"].rstrip("/")
    signer_headers = {"Authorization": f"Bearer {properties['token']}"}
    signer_body = {
        "method": request.method,
        "region": request.context["client_region"],
        "uri": request.url,
        "headers": {key: [val] for key, val in request.headers.items()},
    }

    response = requests.post(f"{signer_url}/v1/aws/s3/sign", headers=signer_headers, json=signer_body)
    try:
        response.raise_for_status()
        response_json = response.json()
    except HTTPError as e:
        raise SignError(f"Failed to sign request {response.status_code}: {signer_body}") from e

    for key, value in response_json["headers"].items():
        request.headers.add_header(key, ", ".join(value))

    request.url = response_json["uri"]

    return request


SIGNERS: dict[str, Callable[[Properties, AWSRequest], AWSRequest]] = {"S3V4RestSigner": s3v4_rest_signer}
