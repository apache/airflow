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
SEC EDGAR helpers shared by the two 10-K examples.

``example_llamaindex_10k.py`` and ``example_langchain_10k.py`` both import this module, which has
no Dag. Set ``EDGAR_USER_AGENT`` to your name and email before running them: SEC requires a
contact address on every EDGAR request.
"""

from __future__ import annotations

import html
import json
import logging
import re
import urllib.request
from pathlib import Path
from typing import Any

from airflow.providers.common.ai.example_dags.document_spec import DocumentSpec

# What each filing must meet before it is embedded: its metadata, and the items it must
# contain, which are the items embedded. See document_spec.py.
SPEC = DocumentSpec.load(Path(__file__).parent / "filings_10k.spec.yaml")

log = logging.getLogger(__name__)

# SEC EDGAR requires a descriptive User-Agent header with a contact email on every request.
# Set this to your name and email before running the examples.
EDGAR_USER_AGENT = "Apache Airflow Example dev@airflow.apache.org"


def _edgar_get_json(url: str) -> Any:
    """GET a JSON endpoint from SEC EDGAR (public, no auth)."""
    req = urllib.request.Request(
        url,
        headers={"User-Agent": EDGAR_USER_AGENT, "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


def _edgar_get_text(url: str) -> str:
    """GET an HTML/text document from SEC EDGAR."""
    req = urllib.request.Request(url, headers={"User-Agent": EDGAR_USER_AGENT})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return resp.read().decode("utf-8", errors="replace")


def _strip_html_tags(html_text: str) -> str:
    """Remove HTML tags and decode entities, such as ``&#160;`` in ``Item&#160;1A``, returning plain text."""
    text = re.sub(r"<[^>]+>", " ", html_text)
    return re.sub(r"\s+", " ", html.unescape(text)).strip()


def _resolve_ticker(ticker: str) -> tuple[int, str]:
    """Look up a company's CIK number and name from its stock ticker.

    Returns (cik, company_name).
    """
    data = _edgar_get_json("https://www.sec.gov/files/company_tickers.json")
    for entry in data.values():
        if entry["ticker"].upper() == ticker.upper():
            return int(entry["cik_str"]), entry["title"]
    raise ValueError(f"Ticker {ticker!r} not found in SEC EDGAR. Check the ticker symbol and try again.")


def _find_latest_annual_report(cik: int) -> dict[str, str]:
    """
    Find the latest annual report the 10-K spec allows, a 10-K or a 10-KT, for a company.

    Returns its URL, document name, form type, filing date, and the date its fiscal year ended.
    """
    padded = f"{cik:010d}"
    recent = _edgar_get_json(f"https://data.sec.gov/submissions/CIK{padded}.json")["filings"]["recent"]
    for i, form in enumerate(recent["form"]):
        if form in SPEC.vocabularies["form_type"]:
            accession = recent["accessionNumber"][i].replace("-", "")
            primary_doc = recent["primaryDocument"][i]
            return {
                "url": f"https://www.sec.gov/Archives/edgar/data/{cik}/{accession}/{primary_doc}",
                "file_name": primary_doc,
                "form_type": form,
                "filing_date": recent["filingDate"][i],
                "fiscal_period_end": recent["reportDate"][i],
            }
    raise ValueError(f"No 10-K or 10-KT filing found for CIK {padded}")


def fetch_filing(ticker: str) -> list[dict] | None:
    """
    Fetch a company's latest annual report and cut it into the items the 10-K spec requires.

    Returns one labeled document per item, or None when the filing breaks the spec: embedding a
    filing whose items cannot be found would index its cover pages and boilerplate instead.
    """
    cik, company_name = _resolve_ticker(ticker)
    filing = _find_latest_annual_report(cik)
    metadata = {
        "cik": f"{cik:010d}",
        "ticker": ticker,
        "company": company_name,
        "form_type": filing["form_type"],
        "fiscal_period_end": filing["fiscal_period_end"],
        "filing_date": filing["filing_date"],
        "file_name": filing["file_name"],
    }
    text = _strip_html_tags(_edgar_get_text(filing["url"]))
    report = SPEC.check([{"text": text, "metadata": metadata}], by_section=True)
    if problems := report["problems"]:
        log.warning(
            "Held back %s's %s (%s): %s",
            ticker,
            filing["form_type"],
            filing["file_name"],
            "; ".join(problems[filing["file_name"]]),
        )
        return None
    return report["ok"]
