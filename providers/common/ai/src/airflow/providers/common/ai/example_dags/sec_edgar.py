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
SEC EDGAR as a source of documents: which filings to fetch, and how EDGAR's fields fill their metadata.

Nothing here is specific to one form type: an :class:`EdgarSource` says which forms to fetch and
how EDGAR's fields fill each filing's metadata, and :data:`FORM_10K` is the one the 10-K examples
use. Each filing is saved as a file for ``DocumentLoaderOperator`` to parse, and its documents are
checked against a document spec afterwards, which describes the document, not where it comes
from. The 10-K examples import this module, which has no Dag, and pass it the ``User-Agent`` for
SEC's requests: SEC requires a contact name and email on every EDGAR request.
"""

from __future__ import annotations

import datetime
import json
import logging
import urllib.request
import uuid
from collections.abc import Iterator
from typing import Any

from pydantic import BaseModel

from airflow.providers.common.compat.sdk import AirflowFailException, ObjectStoragePath

log = logging.getLogger(__name__)


class EdgarSource(BaseModel, extra="forbid", frozen=True):
    """Which SEC EDGAR filings to fetch, and how EDGAR's fields fill each filing's metadata."""

    # Form types to fetch, such as "10-K"; a company's latest filings of any of them are taken.
    forms: list[str]
    # Metadata key: field in EDGAR's list of a company's filings, such as "reportDate".
    metadata: dict[str, str] = {}
    # For an annual report, the metadata key holding the end of the fiscal year it covers, such as
    # "fiscal_period_end": each filing then gets a ``fiscal_year`` from it (see :func:`fiscal_year`).
    fiscal_year_from: str | None = None


# The 10-K examples' source: each company's latest 10-Ks, with the fields the 10-K spec asks for.
# Every filing also gets its company's CIK, ticker and name, and its fiscal year.
FORM_10K = EdgarSource(
    forms=["10-K"],
    metadata={
        "form_type": "form",
        "fiscal_period_end": "reportDate",
        "filing_date": "filingDate",
        "accession_number": "accessionNumber",
    },
    fiscal_year_from="fiscal_period_end",
)


def fiscal_year(period_end: Any) -> int | None:
    """
    Return the fiscal year an annual report covers, from the date its fiscal year ends.

    It is the year the period ends in, except that a 52/53-week year can end in the first days
    of January: a fiscal year that ends on Saturday, January 3, 2026 is fiscal 2025. Taken from
    each filing's own period end, so a company that has since moved its year end still gets the
    right year on its older filings. Returns ``None`` when the date is missing or not a date.
    """
    try:
        end = datetime.date.fromisoformat(period_end)
    except (TypeError, ValueError):
        return None
    return end.year - 1 if end.month == 1 and end.day <= 7 else end.year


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
            metadata = {key: listed[field][i] for key, field in source.metadata.items()}
            if source.fiscal_year_from is not None:
                year = fiscal_year(metadata.get(source.fiscal_year_from))
                if year is not None:
                    metadata["fiscal_year"] = year
            filings.append(
                {
                    "url": f"https://www.sec.gov/Archives/edgar/data/{cik}/{accession}/{primary_doc}",
                    "accession": accession,
                    "file_name": primary_doc,
                    "form": form,
                    "metadata": metadata,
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


def download_filing(ticker: str, folder: str, source: EdgarSource, user_agent: str) -> dict[str, Any]:
    """
    Save a company's latest filing of the forms ``source`` names under ``folder``, unless it is there.

    Each filing has a path of its own, ``<cik>/<accession number>/<document>``, so a filing saved by
    an earlier run is not downloaded again. ``user_agent`` is sent with every request to SEC, and
    must give a name and contact email. Returns the loader's arguments for the filing: the file,
    and the metadata ``source`` maps from EDGAR's fields.
    """
    return download_recent_filings(ticker, folder, source, user_agent, count=1)[0]


def download_recent_filings(
    ticker: str, folder: str, source: EdgarSource, user_agent: str, count: int
) -> list[dict[str, Any]]:
    """
    Save a company's latest ``count`` filings of the forms ``source`` names, newest first.

    Like :func:`download_filing`, for each of the filings: each is saved under its own path,
    once, and the loader's arguments are returned for each. A company with fewer such filings gets
    the ones it has, and a warning in the log.
    """
    if count < 1:
        # A setting to fix, which a retry would read the same way.
        raise AirflowFailException(f"count must be at least 1, got {count}")
    cik, company_name = _resolve_ticker(ticker, user_agent)
    return [
        _save_filing(cik, ticker, company_name, filing, folder, user_agent)
        for filing in _find_filings(cik, source, user_agent, count)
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
