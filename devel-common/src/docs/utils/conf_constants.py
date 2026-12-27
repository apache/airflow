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

import hashlib
import logging
import pathlib
import re
import sys
from collections import defaultdict
from tempfile import TemporaryDirectory
from typing import Any

import requests
from filelock import FileLock
from packaging.version import Version, parse as parse_version
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import airflow
from airflow.configuration import AirflowConfigParser
from sphinx_exts.docs_build.third_party_inventories import THIRD_PARTY_INDEXES

AIRFLOW_REPO_ROOT_PATH = pathlib.Path(__file__).parents[4].resolve()
DOCS_PATH = AIRFLOW_REPO_ROOT_PATH / "docs"
SPELLING_WORDLIST_PATH = DOCS_PATH / "spelling_wordlist.txt"
GENERATED_PATH = AIRFLOW_REPO_ROOT_PATH / "generated"
INVENTORY_CACHE_DIR = GENERATED_PATH / "_inventory_cache"
DEVEL_COMMON_PATH = AIRFLOW_REPO_ROOT_PATH / "devel-common"
SPHINX_DESIGN_STATIC_PATH = DEVEL_COMMON_PATH / "sphinx_design" / "static"


AIRFLOW_CORE_ROOT_PATH = AIRFLOW_REPO_ROOT_PATH / "airflow-core"
AIRFLOW_CORE_DOCS_PATH = AIRFLOW_CORE_ROOT_PATH / "docs"
AIRFLOW_CORE_DOC_STATIC_PATH = AIRFLOW_CORE_DOCS_PATH / "static"
AIRFLOW_CORE_DOCKER_COMPOSE_PATH = AIRFLOW_CORE_DOCS_PATH / "howto" / "docker-compose"
AIRFLOW_CORE_SRC_PATH = AIRFLOW_CORE_ROOT_PATH / "src"
AIRFLOW_FAVICON_PATH = AIRFLOW_CORE_SRC_PATH / "airflow" / "ui" / "public" / "pin_32.png"

AIRFLOW_CTL_ROOT_PATH = AIRFLOW_REPO_ROOT_PATH / "airflow-ctl"
AIRFLOW_CTL_DOCS_PATH = AIRFLOW_CTL_ROOT_PATH / "docs"
AIRFLOW_CTL_DOC_STATIC_PATH = AIRFLOW_CTL_DOCS_PATH / "static"
AIRFLOW_CTL_SRC_PATH = AIRFLOW_CTL_ROOT_PATH / "src"

CHART_PATH = AIRFLOW_CORE_ROOT_PATH / "chart"
CHART_DOC_PATH = AIRFLOW_CORE_DOCS_PATH / "docs"

# Add sphinx_exts to the path so that sphinx can find them
sys.path.append((DEVEL_COMMON_PATH / "src" / "sphinx_exts").as_posix())


def get_global_substitutions(package_version: str, airflow_core: bool) -> dict[str, str]:
    return {
        "version": package_version,
        "airflow-version": airflow.__version__,
        "experimental": "This is an :ref:`experimental feature <experimental>`."
        if airflow_core
        else "This is an :external:ref:`experimental feature <experimental>`.",
    }


def get_rst_epilogue(package_version: str, airflow_core: bool) -> str:
    return "\n".join(
        f".. |{key}| replace:: {replace}"
        for key, replace in get_global_substitutions(package_version, airflow_core).items()
    )


# ``llms-markdown`` is sphinx-llm's Markdown build: its files are served without a charset, so
# curly quotes in them turn into mojibake for clients that default ``text/*`` to Latin-1.
SMARTQUOTES_EXCLUDES = {"builders": ["man", "text", "spelling", "llms-markdown"]}

BASIC_SPHINX_EXTENSIONS = [
    "sphinx.ext.autodoc",
    "sphinx.ext.viewcode",
    "sphinxarg.ext",
    "sphinx.ext.intersphinx",
    "exampleinclude",
    "docroles",
    "removemarktransform",
    "sphinx_copybutton",
    "airflow_intersphinx",
    "python_builtin_xrefs",
    "common_compat_alias",
    "mermaid_svg",
    "airflow_spelling",
    "sphinx_airflow_theme",
    "redirects",
    "substitution_extensions",
    "sphinx_design",
    "pagefind_search",
    "metrics_tables_from_registry",
    "suggest_change_button",
]

# Properties for Swagger OpenAPI generation:
# See https://github.com/SAP/swagger-plugin-for-sphinx
SPHINX_SWAGGER_EXTENSION = "swagger_plugin_for_sphinx"

_SWAGGER_VERSION = "5.32.6"
SWAGGER_PRESENT_URI = f"https://unpkg.com/swagger-ui-dist@{_SWAGGER_VERSION}/swagger-ui-standalone-preset.js"
SWAGGER_BUNDLE_URI = f"https://unpkg.com/swagger-ui-dist@{_SWAGGER_VERSION}/swagger-ui-bundle.js"
SWAGGER_CSS_URI = f"https://unpkg.com/swagger-ui-dist@{_SWAGGER_VERSION}/swagger-ui.css"
# Update these with _SWAGGER_VERSION. A proxy can serve an error page with HTTP 200.
_SWAGGER_UI_SHA256 = {
    SWAGGER_PRESENT_URI: "38f7334300f524e1d456b1c5f6ec45383316283c257444aa9453143fdb434c73",
    SWAGGER_BUNDLE_URI: "4b5a9b35a1adf37f00d39c0bae23cdb37007e2946240ef035137cc85b4d55349",
    SWAGGER_CSS_URI: "ca238f7d7c2cf4480c1e77a9c3b9da915ab216e96ffd354e69076560c650c6de",
}


def cache_swagger_ui_asset(url: str) -> str:
    """Return a local URI for the Swagger plugin to mirror into _static.

    Only inline directives support this. The full-page template emits the URI verbatim.
    """
    cache_dir = GENERATED_PATH / "_swagger_ui_cache" / _SWAGGER_VERSION
    cache_dir.mkdir(parents=True, exist_ok=True)
    asset = cache_dir / pathlib.Path(url).name
    expected = _SWAGGER_UI_SHA256[url]
    # Several packages can build in parallel. Only expose complete files to the plugin.
    with FileLock(f"{asset}.lock"):
        if asset.is_file() and hashlib.sha256(asset.read_bytes()).hexdigest() == expected:
            return asset.as_uri()
        retries = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=(429, 500, 502, 503, 504),
            raise_on_status=False,
            respect_retry_after_header=False,
        )
        with requests.Session() as session:
            adapter = HTTPAdapter(max_retries=retries)
            session.mount("https://", adapter)
            session.mount("http://", adapter)
            response = session.get(url, timeout=30)
            response.raise_for_status()
            if response.status_code != 200 or hashlib.sha256(response.content).hexdigest() != expected:
                raise ValueError(
                    f"Invalid Swagger UI asset from {url} (HTTP {response.status_code}, expected SHA-256 {expected})"
                )
        with TemporaryDirectory(dir=cache_dir) as tmp:
            download = pathlib.Path(tmp) / asset.name
            download.write_bytes(response.content)
            download.replace(asset)
    return asset.as_uri()


def get_rst_filepath_from_path(filepath: pathlib.Path, root: pathlib.Path):
    if filepath.is_dir():
        result = filepath
    else:
        if filepath.name == "__init__.py":
            result = filepath.parent
        else:
            result = filepath.with_name(filepath.stem)
        result /= "index.rst"

    return f"_api/{result.relative_to(root)}"


def get_html_sidebars(package_version: str) -> dict[str, list[str]]:
    """
    Get HTML sidebars for Sphinx documentation.

    :return: Dictionary of HTML sidebars.
    """
    return {
        "**": [
            "version-selector.html",
            "searchbox.html",
            "globaltoc.html",
        ]
        if package_version != "devel"
        else [
            "searchbox.html",
            "globaltoc.html",
        ]
    }


def get_html_theme_options():
    return {
        "hide_website_buttons": True,
        "sidebar_includehidden": True,
        "navbar_links": [
            {"href": "/community/", "text": "Community"},
            {"href": "/meetups/", "text": "Meetups"},
            {"href": "/docs/", "text": "Documentation"},
            {"href": "/registry/", "text": "Registry"},
            {"href": "/use-cases/", "text": "Use Cases"},
            {"href": "/announcements/", "text": "Announcements"},
            {"href": "/blog/", "text": "Blog"},
            {"href": "/ecosystem/", "text": "Ecosystem"},
        ],
    }


def get_html_context(conf_py_path: str):
    return {
        # Variables used to build a button for editing the source code
        #
        # The path is created according to the following template:
        #
        # https://{{ github_host|default("github.com") }}/{{ github_user }}/{{ github_repo }}/
        # {{ theme_vcs_pageview_mode|default("blob") }}/{{ github_version }}{{ conf_py_path }}
        # {{ pagename }}{{ suffix }}
        #
        # More information:
        # https://github.com/readthedocs/readthedocs.org/blob/master/readthedocs/doc_builder/templates/doc_builder/conf.py.tmpl#L100-L103
        # https://github.com/readthedocs/sphinx_rtd_theme/blob/master/sphinx_rtd_theme/breadcrumbs.html#L45
        # https://github.com/apache/airflow-site/blob/91f760c/sphinx_airflow_theme/sphinx_airflow_theme/suggest_change_button.html#L36-L40
        #
        "theme_vcs_pageview_mode": "edit",
        "conf_py_path": conf_py_path,
        "github_user": "apache",
        "github_repo": "airflow",
        "github_version": "main",
        "display_github": "main",
        "suffix": ".rst",
    }


def get_configs_and_deprecations(
    package_version: Version,
    config_descriptions: dict[str, dict[str, Any]],
) -> tuple[dict[str, dict[str, tuple[str, str, str]]], dict[str, dict[str, tuple[str, str, str]]]]:
    deprecated_options: dict[str, dict[str, tuple[str, str, str]]] = defaultdict(dict)
    for (section, key), (
        (deprecated_section, deprecated_key, since_version)
    ) in AirflowConfigParser.deprecated_options.items():
        deprecated_options[deprecated_section][deprecated_key] = section, key, since_version
    # We want the default/example we show in the docs to reflect the value _after_
    # the config has been templated, not before
    # e.g. {{dag_id}} in default_config.cfg -> {dag_id} in airflow.cfg, and what we want in docs
    keys_to_format = ["default", "example"]
    for conf_section in config_descriptions.values():
        for option_name, option in list(conf_section["options"].items()):
            for key in keys_to_format:
                if option[key] and "{{" in option[key]:
                    option[key] = option[key].replace("{{", "{").replace("}}", "}")
            version_added = option["version_added"]
            if version_added is not None and parse_version(version_added) > package_version:
                del conf_section["options"][option_name]

    # Sort options, config and deprecated options for JINJA variables to display
    for config in config_descriptions.values():
        config["options"] = {k: v for k, v in sorted(config["options"].items())}
    configs = {k: v for k, v in sorted(config_descriptions.items())}
    for section in deprecated_options:
        deprecated_options[section] = {k: v for k, v in sorted(deprecated_options[section].items())}
    return configs, deprecated_options


def get_autodoc_mock_imports() -> list[str]:
    return [
        "MySQLdb",
        "adal",
        "alibabacloud_adb20211201",
        "alibabacloud_tea_openapi",
        "analytics",
        "azure",
        "azure.cosmos",
        "azure.datalake",
        "azure.kusto",
        "azure.mgmt",
        "boto3",
        "botocore",
        "bson",
        "cassandra",
        "celery",
        "cloudant",
        "cryptography",
        "datadog",
        "distributed",
        "docker",
        "google",
        "google_auth_httplib2",
        "googleapiclient",
        "grpc",
        "hdfs",
        "httplib2",
        "jaydebeapi",
        "jenkins",
        "jira",
        "kubernetes",
        "msrestazure",
        "oss2",
        "oracledb",
        "pandas",
        "pandas_gbq",
        "paramiko",
        "pinotdb",
        "psycopg",
        "psycopg2",
        "pydruid",
        "pyhive",
        "pyhive",
        "pymongo",
        "pymssql",
        "pysftp",
        "qds_sdk",
        "redis",
        "simple_salesforce",
        "slack_sdk",
        "smbclient",
        "snowflake",
        "sqlalchemy-drill",
        "telegram",
        "tenacity",
        "vertica_python",
        "winrm",
        "zenpy",
    ]


def _get_third_party_mapping(pkg_names: list[str]) -> dict[str, tuple[str, tuple[str]]]:
    """Build intersphinx mapping for third-party packages, skipping those without cached inventories."""
    mapping: dict[str, tuple[str, tuple[str]]] = {}
    for pkg_name in pkg_names:
        inv_path = INVENTORY_CACHE_DIR / pkg_name / "objects.inv"
        if not inv_path.exists():
            continue
        mapping[pkg_name] = (
            f"{THIRD_PARTY_INDEXES[pkg_name]}/",
            (str(inv_path),),
        )
    return mapping


def get_intersphinx_mapping() -> dict[str, tuple[str, tuple[str]]]:
    return _get_third_party_mapping(
        [
            "boto3",
            "celery",
            "dateutil",
            "docker",
            "hdfs",
            "jinja2",
            "mongodb",
            "pandas",
            "python",
            "requests",
            "sqlalchemy",
        ]
    )


def get_google_intersphinx_mapping() -> dict[str, tuple[str, tuple[str]]]:
    return _get_third_party_mapping(
        [
            "google-api-core",
            "google-cloud-automl",
            "google-cloud-bigquery",
            "google-cloud-bigquery-datatransfer",
            "google-cloud-bigquery-storage",
            "google-cloud-bigtable",
            "google-cloud-container",
            "google-cloud-core",
            "google-cloud-datacatalog",
            "google-cloud-datastore",
            "google-cloud-dlp",
            "google-cloud-kms",
            "google-cloud-language",
            "google-cloud-monitoring",
            "google-cloud-pubsub",
            "google-cloud-redis",
            "google-cloud-spanner",
            "google-cloud-speech",
            "google-cloud-storage",
            "google-cloud-tasks",
            "google-cloud-texttospeech",
            "google-cloud-translate",
            "google-cloud-videointelligence",
            "google-cloud-vision",
        ]
    )


BASIC_AUTOAPI_IGNORE_PATTERNS = [
    "*/airflow/_vendor/*",
    "*/airflow/executors/*",
    "*/_internal*",
    "*/node_modules/*",
    "*/.pnpm-store/*",
    "*/migrations/*",
    "*/contrib/*",
    "*/example_taskflow_api_docker_virtualenv.py",
    "*/example_dag_decorator.py",
    "*/conftest.py",
    "*/tests/__init__.py",
    "*/tests/system/__init__.py",
    "*/tests/system/*/tests/*",
    "*/tests/system/example_empty.py",
]

IGNORE_PATTERNS_RECOGNITION = re.compile(r"\[AutoAPI\] .* Ignoring \s (?P<path>/[\w/.]*)", re.VERBOSE)


# Make the "Ignoring /..." log messages slightly less verbose
def filter_autoapi_ignore_entries(record: logging.LogRecord) -> bool:
    matches = IGNORE_PATTERNS_RECOGNITION.search(record.msg)
    if not matches:
        return True
    if matches["path"].endswith("__init__.py"):
        record.msg = record.msg.replace("__init__.py", "")
        return True
    return False


AUTOAPI_OPTIONS = [
    "members",
    "undoc-members",
    "show-inheritance",
    "show-module-summary",
    "special-members",
]

SUPPRESS_WARNINGS = [
    "autoapi.python_import_resolution",
]


def skip_util_classes_extension(app, what, name, obj, skip, options):
    if what == "data" and "STATICA_HACK" in name:
        skip = True
    elif ":sphinx-autoapi-skip:" in obj.docstring:
        skip = True
    elif ":meta private:" in obj.docstring:
        skip = True
    return skip
