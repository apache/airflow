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
from calendar import month_abbr
from collections.abc import Iterable, Iterator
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


def _days(start: str | None, end: str) -> int:
    """The days from the start of a period to its end, or 0 for a value at one date, such as a balance."""
    if start is None:
        return 0
    return (datetime.date.fromisoformat(end) - datetime.date.fromisoformat(start)).days


def _is_a_year(start: str | None, end: str) -> bool:
    """Whether a period is a fiscal year: 52 or 53 weeks, or a calendar year."""
    return 350 <= _days(start, end) <= 380


def _is_a_quarter(start: str | None, end: str) -> bool:
    """Whether a period is a fiscal quarter: 12 to 14 weeks, or three calendar months."""
    return 80 <= _days(start, end) <= 100


def _month_ended(end: str) -> tuple[int, int]:
    """
    Return the year and month a period covers last.

    A 52/53-week period can end in the first days of the next month: one that ends on
    November 2, 2025 covers October last.
    """
    date = datetime.date.fromisoformat(end)
    if date.day <= 7:
        date = date.replace(day=1) - datetime.timedelta(days=1)
    return date.year, date.month


def fiscal_quarter(period_end: str, year_end_month: int) -> tuple[int, int]:
    """Return the fiscal year and quarter of a quarter's last day, for a fiscal year that ends in a month."""
    year, month = _month_ended(period_end)
    months_into_year = (month - year_end_month) % 12 or 12
    return year + (month > year_end_month), (months_into_year + 2) // 3


# The reports whose numbers are taken; a prospectus, for one, can give other figures. A year counts
# only from an annual report: Amazon's 10-Qs also give the twelve months to the end of the quarter.
_ANNUAL_REPORTS = {"10-K", "10-K/A"}
_PERIODIC_REPORTS = {"10-Q", "10-Q/A", *_ANNUAL_REPORTS}


def _first_reported(rows: list[dict[str, Any]], *, years: bool) -> dict[str, dict[str, Any]]:
    """Return a tag's fiscal years, or its quarters, by last day, each from the first report that gave it."""
    forms, is_wanted = (_ANNUAL_REPORTS, _is_a_year) if years else (_PERIODIC_REPORTS, _is_a_quarter)
    first: dict[str, dict[str, Any]] = {}
    for row in rows:
        end = row["end"]
        if row.get("form") not in forms or not is_wanted(row.get("start"), end):
            continue
        if end not in first or row["filed"] < first[end]["filed"]:
            first[end] = row
    return first


def quarterly_numbers(
    company_facts: dict[str, Any], source: EdgarSource, count: int = 12
) -> list[dict[str, Any]]:
    """
    Return a company's numbers for its latest ``count`` fiscal quarters, from SEC's company facts.

    Each is as first reported, in US dollars, with the report it comes from: a later report can
    restate a quarter. Companies don't report their fourth quarter on its own, so it is worked out as
    the year minus the first three quarters, and marked ``derived``. For each of the source's
    ``numbers`` and quarter, the value is picked as :func:`annual_numbers` does, and comes from the first
    report that gave it under any of the tags. A fourth quarter is worked out within one tag, since two
    tags can mean different totals. A quarter a company didn't report, or whose tags disagree on a
    total, is left out.
    """
    reported = company_facts.get("facts", {}).get("us-gaap", {})
    values = {
        tag: reported[tag]["units"].get("USD", [])
        for candidates in source.numbers.values()
        for tag in candidates
        if tag in reported
    }
    # From the fiscal years themselves: EDGAR gives a year end too, but only the latest one's date.
    year_ends = [end for rows in values.values() for end in _first_reported(rows, years=True)]
    if not year_ends:
        return []
    _, year_end_month = _month_ended(max(year_ends))

    numbers: dict[tuple[int, int], dict[str, dict[str, Any]]] = {}
    for metric, candidates in source.numbers.items():
        by_quarter: dict[tuple[int, int], dict[str, dict[str, Any]]] = {}
        for tag in candidates:
            for quarter, row in _quarters(values.get(tag, []), year_end_month).items():
                by_quarter.setdefault(quarter, {})[tag] = row
        for quarter, rows in by_quarter.items():
            picked = _pick({tag: row["val"] for tag, row in rows.items()}, is_total=metric in source.totals)
            if picked is None:
                continue
            # Alphabet moved its revenue to another tag, under which a later report repeats the quarter.
            same = [tag for tag in rows if rows[tag]["val"] == rows[picked]["val"]]
            first = min(same, key=lambda tag: rows[tag]["filed"])
            numbers.setdefault(quarter, {})[metric] = {**rows[first], "xbrl_tag": first}
    return [
        {
            "fiscal_year": year,
            "fiscal_quarter": quarter,
            "period_start": row["start"],
            "period_end": row["end"],
            "metric": metric,
            "value": row["val"],
            "derived": row["derived"],
            "xbrl_tag": row["xbrl_tag"],
            "form_type": row["form"],
            "accession_number": row["accn"],
            "filing_date": row["filed"],
        }
        for year, quarter in sorted(numbers)[-count:]
        for metric, row in numbers[year, quarter].items()
    ]


def _quarters(rows: list[dict[str, Any]], year_end_month: int) -> dict[tuple[int, int], dict[str, Any]]:
    """Return one tag's quarters by fiscal year and quarter, with each fourth quarter worked out."""
    quarters = {
        fiscal_quarter(end, year_end_month): {**row, "derived": False}
        for end, row in _first_reported(rows, years=False).items()
    }
    for end, row in _first_reported(rows, years=True).items():
        year, quarter = fiscal_quarter(end, year_end_month)
        first_three = [quarters[year, number] for number in (1, 2, 3) if (year, number) in quarters]
        # Not a year that ended in another month, before the company moved its year end.
        if quarter != 4 or (year, 4) in quarters or len(first_three) < 3:
            continue
        third_quarter_end = datetime.date.fromisoformat(first_three[-1]["end"])
        quarters[year, 4] = {
            **row,
            "start": (third_quarter_end + datetime.timedelta(days=1)).isoformat(),
            "val": row["val"] - sum(earlier["val"] for earlier in first_three),
            "derived": True,
        }
    return quarters


def fiscal_calendar(numbers: list[dict[str, Any]], metrics: Iterable[str]) -> dict[str, Any]:
    """
    Say which months a company's fiscal quarters cover, and which of ``metrics`` are missing.

    ``numbers`` are the company's :func:`quarterly_numbers`. Fiscal quarters don't line up across
    companies: Apple's first quarter ends in December, Microsoft's in September.
    """
    calendar: dict[str, Any] = {}
    ends = {(row["fiscal_year"], row["fiscal_quarter"]): row["period_end"] for row in numbers}
    for (_, quarter), end in sorted(ends.items()):
        _, last = _month_ended(end)
        first = (last - 3) % 12 + 1
        calendar[f"q{quarter}_months"] = f"{month_abbr[first]}-{month_abbr[last]}"
    (year, quarter), latest = min(ends), max(ends)
    calendar["first_quarter"] = f"FY{year} Q{quarter}"
    calendar["latest_quarter"] = f"FY{latest[0]} Q{latest[1]}"
    found = {(row["fiscal_year"], row["fiscal_quarter"], row["metric"]) for row in numbers}
    missing = []
    while (year, quarter) <= latest:
        missing += [
            f"FY{year} Q{quarter} {metric}" for metric in metrics if (year, quarter, metric) not in found
        ]
        year, quarter = (year, quarter + 1) if quarter < 4 else (year + 1, 1)
    calendar["missing"] = "; ".join(missing)
    return calendar


def download_company_facts(company_id: int, user_agent: str) -> dict[str, Any]:
    """Fetch SEC's company facts: every number a company has reported in XBRL, by tag. ``company_id`` is its CIK."""
    return _edgar_get_json(
        f"https://data.sec.gov/api/xbrl/companyfacts/CIK{company_id:010d}.json", user_agent
    )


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
        company_facts = download_company_facts(cik, user_agent)
        for filing in filings:
            filing["metadata"].update(
                annual_numbers(company_facts, filing["accession_number"], filing["period_end"], source)
            )
    return [_save_filing(cik, ticker, company_name, filing, folder, user_agent) for filing in filings]


def write_whole(path: ObjectStoragePath, content: bytes) -> None:
    """
    Write a file so that nobody finds part of it, replacing the one that is there.

    It is written under a name of its own and then moved into place, so a task killed while writing,
    or a full disk, never leaves a partial file that a later run or a reader takes as whole.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f".{path.name}.{uuid.uuid4().hex}.part")
    partial.write_bytes(content)
    partial.move(path)


def _save_filing(
    cik: int, ticker: str, company_name: str, filing: dict[str, Any], folder: str, user_agent: str
) -> dict[str, Any]:
    """Save one filing under ``<cik>/<accession number>/<document>``, unless it is there."""
    path = ObjectStoragePath(folder) / str(cik) / filing["accession"] / filing["file_name"]
    if not path.exists():
        write_whole(path, _edgar_get_bytes(filing["url"], user_agent))
    return {
        "source_path": str(path),
        "metadata_fields": {
            "cik": f"{cik:010d}",
            "ticker": ticker,
            "company": company_name,
            **filing["metadata"],
        },
    }
