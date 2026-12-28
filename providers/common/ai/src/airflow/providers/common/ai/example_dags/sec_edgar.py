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
"""
SEC EDGAR as a source of documents, for any spec with a ``source.sec_edgar`` section.

Nothing here is specific to one form type: the spec says which forms to fetch, how EDGAR's fields
fill its metadata, and what each filing must contain. Each filing is saved as a file for
``DocumentLoaderOperator`` to parse, and its documents are checked against the spec afterwards.
The 10-K examples import this module, which has no Dag, and pass it the ``User-Agent`` for SEC's
requests: SEC requires a contact name and email on every EDGAR request.
"""

from __future__ import annotations

import json
import logging
import urllib.request
import uuid
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import AirflowFailException, ObjectStoragePath

if TYPE_CHECKING:
    from airflow.providers.common.ai.example_dags.document_spec import DocumentSpec, EdgarSource, SpecCheck

log = logging.getLogger(__name__)


def _edgar_get_json(url: str, user_agent: str) -> Any:
    """GET a JSON endpoint from SEC EDGAR (public, no auth)."""
    req = urllib.request.Request(
        url,
        headers={"User-Agent": user_agent, "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


def _edgar_get_bytes(url: str, user_agent: str) -> bytes:
    """GET a document from SEC EDGAR, such as a filing's HTML, whole."""
    req = urllib.request.Request(url, headers={"User-Agent": user_agent})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return resp.read()


def _resolve_ticker(ticker: str, user_agent: str) -> tuple[int, str]:
    """Look up a company's CIK number and name from its stock ticker.

    Returns (cik, company_name).
    """
    data = _edgar_get_json("https://www.sec.gov/files/company_tickers.json", user_agent)
    for entry in data.values():
        if entry["ticker"].upper() == ticker.upper():
            return int(entry["cik_str"]), entry["title"]
    raise ValueError(f"Ticker {ticker!r} not found in SEC EDGAR. Check the ticker symbol and try again.")


def _filing_lists(cik: int, user_agent: str) -> Iterator[dict[str, list]]:
    """
    Yield EDGAR's lists of a company's filings, newest first, each fetched only when it is asked for.

    The first holds the last year's filings, or the last 1,000. A bank files so many that it holds
    a single 10-K; the older filings are in further files with the same columns.
    """
    base = "https://data.sec.gov/submissions"
    filings = _edgar_get_json(f"{base}/CIK{cik:010d}.json", user_agent)["filings"]
    yield filings["recent"]
    for page in sorted(filings.get("files") or [], key=lambda page: page["filingTo"], reverse=True):
        yield _edgar_get_json(f"{base}/{page['name']}", user_agent)


def _find_filings(cik: int, source: EdgarSource, user_agent: str, count: int) -> list[dict[str, Any]]:
    """
    Find a company's latest ``count`` filings of the forms the source names, newest first.

    Returns each filing's URL, accession number, document name and form, and the metadata the
    source maps from EDGAR's fields.
    """
    padded = f"{cik:010d}"
    filings = []
    for listed in _filing_lists(cik, user_agent):
        for i, form in enumerate(listed["form"]):
            if form not in source.forms:
                continue
            accession = listed["accessionNumber"][i].replace("-", "")
            primary_doc = listed["primaryDocument"][i]
            filings.append(
                {
                    "url": f"https://www.sec.gov/Archives/edgar/data/{cik}/{accession}/{primary_doc}",
                    "accession": accession,
                    "file_name": primary_doc,
                    "form": form,
                    "metadata": {key: listed[field][i] for key, field in source.metadata.items()},
                }
            )
            if len(filings) == count:
                return filings
    if not filings:
        # Without this, the index Dag would quietly skip the company. A retry finds no more.
        raise AirflowFailException(f"No {' or '.join(source.forms)} filing found for CIK {padded}")
    log.warning(
        "Found %d %s filings for CIK %s on EDGAR, fewer than the %d asked for",
        len(filings),
        " or ".join(source.forms),
        padded,
        count,
    )
    return filings


def download_filing(ticker: str, folder: str, spec: DocumentSpec, user_agent: str) -> dict[str, Any]:
    """
    Save a company's latest filing of the forms ``spec`` names under ``folder``, unless it is there.

    Each filing has a path of its own, ``<cik>/<accession number>/<document>``, so a filing saved by
    an earlier run is not downloaded again. ``user_agent`` is sent with every request to SEC, and
    must give a name and contact email. Returns the loader's arguments for the filing: the file,
    and the metadata the spec's source maps from EDGAR's fields.
    """
    return download_recent_filings(ticker, folder, spec, user_agent, count=1)[0]


def download_recent_filings(
    ticker: str, folder: str, spec: DocumentSpec, user_agent: str, count: int
) -> list[dict[str, Any]]:
    """
    Save a company's latest ``count`` filings of the forms ``spec`` names, newest first.

    Like :func:`download_filing`, for each of the filings: each is saved under its own path,
    once, and the loader's arguments are returned for each. A company with fewer such filings gets
    the ones it has, and a warning in the log.
    """
    if spec.source is None or spec.source.sec_edgar is None:
        # A setting to fix, which a retry would read the same way.
        raise AirflowFailException(
            f"The {spec.document_type} spec has no source.sec_edgar section to fetch from"
        )
    if count < 1:
        raise AirflowFailException(f"count must be at least 1, got {count}")
    cik, company_name = _resolve_ticker(ticker, user_agent)
    return [
        _save_filing(cik, ticker, company_name, filing, folder, user_agent)
        for filing in _find_filings(cik, spec.source.sec_edgar, user_agent, count)
    ]


def _save_filing(
    cik: int, ticker: str, company_name: str, filing: dict[str, Any], folder: str, user_agent: str
) -> dict[str, Any]:
    """Save one filing under ``<cik>/<accession number>/<document>``, unless it is there."""
    path = ObjectStoragePath(folder) / str(cik) / filing["accession"] / filing["file_name"]
    if not path.exists():
        content = _edgar_get_bytes(filing["url"], user_agent)
        path.parent.mkdir(parents=True, exist_ok=True)
        # Written under a name of its own and then moved into place, so a task killed while
        # writing, or a full disk, never leaves a partial file that a later run takes as saved.
        partial = path.with_name(f".{path.name}.{uuid.uuid4().hex}.part")
        partial.write_bytes(content)
        partial.move(path)
    return {
        "source_path": str(path),
        "metadata_fields": {
            "cik": f"{cik:010d}",
            "ticker": ticker,
            "company": company_name,
            **filing["metadata"],
        },
    }


def check_filing(documents: list[dict], spec: DocumentSpec) -> SpecCheck:
    """
    Check a loaded filing against ``spec``, and cut it into the items the spec requires.

    Returns the spec check: one labeled document per item in ``passed``, or, when the filing
    breaks the spec, nothing passed and the reasons in ``held_back``. Embedding a filing whose
    items cannot be found would index its cover pages and boilerplate instead.
    """
    report = spec.check(documents, by_section=True)
    if report.held_back:
        # Any of these may be what is missing, which is a reason to hold the filing back.
        metadata = documents[0]["metadata"]
        ticker = metadata.get("ticker")
        log.warning(
            "Held back %s %s (%s): %s",
            f"{ticker}'s" if ticker else "a",
            metadata.get("form_type", "filing"),
            metadata.get("file_name"),
            "; ".join(reason for reasons in report.held_back.values() for reason in reasons),
        )
    return report
