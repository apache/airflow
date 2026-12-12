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
fill its metadata, and what each filing must contain. The 10-K examples import this module, which
has no Dag, and pass it the ``User-Agent`` for SEC's requests: SEC requires a contact name and email
on every EDGAR request.
"""

from __future__ import annotations

import html
import json
import logging
import re
import urllib.request
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import AirflowFailException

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


def _edgar_get_text(url: str, user_agent: str) -> str:
    """GET an HTML/text document from SEC EDGAR."""
    req = urllib.request.Request(url, headers={"User-Agent": user_agent})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return resp.read().decode("utf-8", errors="replace")


# Tags that start a new block of text when a browser shows the page. Every other tag, such as a
# ``span`` or an inline XBRL tag, sits inside a line, so it is dropped without a space: a heading
# split across spans mid-word (``RIS</span><span>K FACTORS``) stays one word.
_BLOCK_TAG = re.compile(
    r"</?(?:address|article|aside|blockquote|br|caption|dd|div|dl|dt|figcaption|figure|footer|"
    r"h[1-6]|header|hr|li|main|nav|ol|p|pre|section|table|tbody|td|tfoot|th|thead|tr|ul)\b[^>]*>",
    re.IGNORECASE,
)


def _strip_html_tags(html_text: str) -> str:
    """
    Return the text of a filing's HTML, one line per block, with entities decoded.

    Block elements, such as ``div``, ``p`` and table cells, end lines, so each item heading starts
    a line, which is how the spec tells a heading from a reference. Entities are decoded, so
    ``Item&#160;1A`` reads ``Item 1A``.
    """
    text = re.sub(r"<[^>]+>", "", _BLOCK_TAG.sub("\n", html_text))
    lines = (" ".join(line.split()) for line in html.unescape(text).splitlines())
    return "\n".join(line for line in lines if line)


def _resolve_ticker(ticker: str, user_agent: str) -> tuple[int, str]:
    """Look up a company's CIK number and name from its stock ticker.

    Returns (cik, company_name).
    """
    data = _edgar_get_json("https://www.sec.gov/files/company_tickers.json", user_agent)
    for entry in data.values():
        if entry["ticker"].upper() == ticker.upper():
            return int(entry["cik_str"]), entry["title"]
    raise ValueError(f"Ticker {ticker!r} not found in SEC EDGAR. Check the ticker symbol and try again.")


def _find_latest_filing(cik: int, source: EdgarSource, user_agent: str) -> dict[str, Any]:
    """
    Find a company's latest filing of one of the forms the source names.

    Returns its URL, document name and form, and the metadata the source maps from EDGAR's fields.
    """
    padded = f"{cik:010d}"
    submissions = _edgar_get_json(f"https://data.sec.gov/submissions/CIK{padded}.json", user_agent)
    recent = submissions["filings"]["recent"]
    for i, form in enumerate(recent["form"]):
        if form in source.forms:
            accession = recent["accessionNumber"][i].replace("-", "")
            primary_doc = recent["primaryDocument"][i]
            return {
                "url": f"https://www.sec.gov/Archives/edgar/data/{cik}/{accession}/{primary_doc}",
                "file_name": primary_doc,
                "form": form,
                "metadata": {key: recent[field][i] for key, field in source.metadata.items()},
            }
    raise ValueError(f"No {' or '.join(source.forms)} filing found for CIK {padded}")


def fetch_filing(ticker: str, spec: DocumentSpec, user_agent: str) -> SpecCheck:
    """
    Fetch a company's latest filing of the forms ``spec`` names, and cut it into the items it requires.

    ``user_agent`` is sent with every request to SEC, and must give a name and contact email.
    Returns the spec check: one labeled document per item in ``passed``, or, when the filing
    breaks the spec, nothing passed and the reasons in ``held_back``. Embedding a filing whose
    items cannot be found would index its cover pages and boilerplate instead.
    """
    if spec.source is None or spec.source.sec_edgar is None:
        # A setting to fix, which a retry would read the same way.
        raise AirflowFailException(
            f"The {spec.document_type} spec has no source.sec_edgar section to fetch from"
        )
    cik, company_name = _resolve_ticker(ticker, user_agent)
    filing = _find_latest_filing(cik, spec.source.sec_edgar, user_agent)
    metadata = {
        "cik": f"{cik:010d}",
        "ticker": ticker,
        "company": company_name,
        **filing["metadata"],
        "file_name": filing["file_name"],
    }
    text = _strip_html_tags(_edgar_get_text(filing["url"], user_agent))
    report = spec.check([{"text": text, "metadata": metadata}], by_section=True)
    if report.held_back:
        log.warning(
            "Held back %s's %s (%s): %s",
            ticker,
            filing["form"],
            filing["file_name"],
            "; ".join(report.held_back[filing["file_name"]]),
        )
    return report
