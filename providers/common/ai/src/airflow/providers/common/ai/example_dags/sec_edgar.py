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
    # For an annual report, the numbers to take from SEC's company facts. Metadata key: the US GAAP
    # tags a company may report the number under, in the order to try them (see :func:`annual_numbers`).
    numbers: dict[str, list[str]] = {}
    # The numbers whose first tag names a total, of which the other tags can give only a part.
    totals: list[str] = []


# The 10-K examples' source: each company's latest 10-Ks, with the fields the 10-K spec asks for.
# Every filing also gets its company's CIK, ticker and name, its fiscal year, and the numbers it
# reported for that year, in US dollars.
FORM_10K = EdgarSource(
    forms=["10-K"],
    metadata={
        "form_type": "form",
        "fiscal_period_end": "reportDate",
        "filing_date": "filingDate",
        "accession_number": "accessionNumber",
    },
    fiscal_year_from="fiscal_period_end",
    numbers={
        # Lyft reports both of the first two; Revenues, its total, comes first. TJX and Valero use
        # only the third.
        "revenue": [
            "Revenues",
            "RevenueFromContractWithCustomerExcludingAssessedTax",
            "RevenueFromContractWithCustomerIncludingAssessedTax",
            "SalesRevenueNet",
        ],
        "operating_income": ["OperatingIncomeLoss"],
        # Broadcom reports its net income only as ProfitLoss.
        "net_income": ["NetIncomeLoss", "ProfitLoss"],
    },
    totals=["revenue"],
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


def annual_numbers(
    company_facts: dict[str, Any], accession_number: str, period_end: str, source: EdgarSource
) -> dict[str, float]:
    """
    Pick the numbers one annual report gives for its own fiscal year, from SEC's company facts.

    ``company_facts`` lists every value a company has reported, under each US GAAP tag. A 10-K gives
    earlier years' numbers too, and sometimes a quarter's, so a value counts only when this filing
    reported it for the year ending on ``period_end``. For each of the source's ``numbers`` the first
    tag with such a value is taken. A number with none is left out, and so is one of the source's
    ``totals`` when its tags disagree (see :func:`_pick`).
    """
    reported = company_facts.get("facts", {}).get("us-gaap", {})
    numbers = {}
    for name, tags in source.numbers.items():
        values: dict[str, float] = {}
        for tag in tags:
            for row in reported.get(tag, {}).get("units", {}).get("USD", []):
                if (
                    row.get("accn") == accession_number
                    and row["end"] == period_end
                    and _is_a_year(row.get("start"), row["end"])
                ):
                    values.setdefault(tag, row["val"])
        picked = _pick(values, is_total=name in source.totals)
        if picked is not None:
            numbers[name] = values[picked]
        elif values:
            log.warning("Left out %s of %s: its tags disagree: %s", name, accession_number, values)
    return numbers


def _pick(values: dict[str, float], *, is_total: bool) -> str | None:
    """
    Pick the tag to take a number from: the first, unless it should be a total and another gives more.

    Lyft's Revenues is more than its revenue from contracts, which is a part of it. When Revenues is
    less, it can't be told which is the total: it is Revenues for Williams, and the other tag for
    Flowserve, whose Revenues is 0. No number is better than a wrong one.
    """
    first = next(iter(values), None)
    if first is not None and is_total and max(values.values()) > values[first]:
        return None
    return first


def _is_a_year(start: str | None, end: str) -> bool:
    """Whether a period is a fiscal year: 52 or 53 weeks, or a calendar year."""
    if start is None:
        return False
    days = (datetime.date.fromisoformat(end) - datetime.date.fromisoformat(start)).days
    return 350 <= days <= 380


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

    Returns each filing's URL, accession number, period end, document name and form, and the
    metadata the source maps from EDGAR's fields.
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
                    "accession_number": listed["accessionNumber"][i],
                    "period_end": listed["reportDate"][i],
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
    and the metadata ``source`` maps from EDGAR's fields, with the numbers it names.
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
    filings = _find_filings(cik, source, user_agent, count)
    if source.numbers:
        # One request for all of a company's filings.
        company_facts = _edgar_get_json(
            f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json", user_agent
        )
        for filing in filings:
            filing["metadata"].update(
                annual_numbers(company_facts, filing["accession_number"], filing["period_end"], source)
            )
    return [_save_filing(cik, ticker, company_name, filing, folder, user_agent) for filing in filings]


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
