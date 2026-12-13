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
The parts of the LlamaIndex 10-K examples that another Dag can reuse.

Where the filings' chunks are stored, how a filing is identified, and how the statements in a
report are checked against the passages they cite. This module has no Dag, so a Dag can import
it without building the example's Dags.
"""

from __future__ import annotations

import re
from decimal import Decimal
from typing import Any

from airflow.providers.common.compat.sdk import BaseHook

# The Postgres database, with the pgvector extension, that holds every filing's chunks, and the
# table they go in, which PGVectorStore creates as data_filings_10k. The example Dags open it
# with filings_store() below.
PGVECTOR_CONN_ID = "pgvector_default"
FILINGS_TABLE = "filings_10k"
# The embedding model, and the size of its vectors, which the table is created with.
EMBED_MODEL = "text-embedding-3-small"
EMBED_DIM = 1536

# A statement in the report is published only when it cites at least this many retrieved
# passages, all from the company it is about, quotes one of them, and states no figure they don't
# hold. Raise it to ask for more passages.
MIN_SOURCES_PER_FINDING = 1


# [START 10k_filings_store]
def filings_store():
    """
    Return the pgvector store that holds every filing's chunks.

    The Dags pass this function, not a store, so the connection is read when a task runs, not
    each time the Dag file is parsed. Full-text search is set up when the table is created, so
    the chunks can also be searched by keyword without being embedded again.
    """
    from llama_index.vector_stores.postgres import PGVectorStore

    conn = BaseHook.get_connection(PGVECTOR_CONN_ID)
    return PGVectorStore.from_params(
        host=conn.host,
        port=str(conn.port or 5432),
        database=conn.schema,
        user=conn.login,
        # The password goes to the database drivers directly, never into the connection URL:
        # from_params writes it there unescaped, where an "@" or a "%" in it is misread.
        password="",
        create_engine_kwargs={"connect_args": {"password": conn.password}},
        table_name=FILINGS_TABLE,
        embed_dim=EMBED_DIM,
        hybrid_search=True,
        text_search_config="english",
    )


def filing_id(metadata: dict) -> str:
    """
    Identify a filing by its filer, form and fiscal period, such as ``0000320193/10-K/2025-09-27``.

    Every chunk of a filing carries this ``document_id``, so indexing the filing again replaces
    its chunks, and the next year's filing gets an ID of its own.
    """
    return f"{metadata['cik']}/{metadata['form_type']}/{metadata['fiscal_period_end']}"


# [END 10k_filings_store]


def describe_source(source: dict) -> str:
    """Name a retrieved passage's filing and item, such as ``AAPL fiscal 2025 10-K, Item 7. ...``."""
    return f"{source['ticker']} fiscal {source['fiscal_year']} {source['form_type']}, {source['section']}"


def source_label(label: str) -> str:
    """Write a source label the way the passages show it: ``"[s3] "`` becomes ``"S3"``."""
    return re.sub(r"[\s\[\]]", "", label).upper()


# Quotation marks and dashes a model may type differently from the filing's text.
_PLAIN_PUNCTUATION = str.maketrans(
    {
        "\u2018": "'",
        "\u2019": "'",
        "\u201c": '"',
        "\u201d": '"',
        "\u2013": "-",
        "\u2014": "-",
    }
)


def _comparable(text: str) -> str:
    """Text as a quote is compared: plain quotation marks and dashes, single spaces, any case."""
    return " ".join(text.translate(_PLAIN_PUNCTUATION).split()).casefold()


# A figure in a statement or a passage, such as 14, 1,234 or 96.2 (in "14%", "$1,234" or "96.2
# billion"). Not a number inside a word or a form name, such as the 3 in "S3" or the 10 in "10-K".
_FIGURE = re.compile(r"(?<![\w.])\d[\d,]*(?:\.\d+)?(?![\w-])")


def _figures(text: str) -> dict[str, str]:
    """
    The figures in a text, each as a plain number mapped to how the text writes it.

    ``1,234.0`` and ``1234`` are the same figure. Years, such as 2025, are left out: a statement
    names the fiscal year its passages are from, which a passage need not repeat.
    """
    figures: dict[str, str] = {}
    for match in _FIGURE.finditer(text):
        written = match.group().rstrip(",")
        number = Decimal(written.replace(",", ""))
        if number == number.to_integral_value() and 1900 <= number <= 2100 and "," not in written:
            continue
        figures.setdefault(format(number.normalize(), "f"), written)
    return figures


def unsupported_reason(statement: dict, sources: dict[str, dict]) -> str | None:
    """
    Say why the retrieved passages don't support a statement, or return None when they do.

    ``statement`` is a finding or a key risk from the report: a ``ticker``, the labels of the
    passages it cites in ``sources``, and a ``quote`` copied from one of them. ``sources`` maps
    each label the model saw, such as ``S3``, to that passage's text, filing and item. A
    statement is supported when it cites at least ``MIN_SOURCES_PER_FINDING`` passages, each one
    retrieved and from the statement's company, its quote is in one of them, and every figure it
    states, apart from years, is in one of them too: a statement that quotes "net sales rose 15%"
    but says 18% is held back.
    """
    cited = [source_label(label) for label in statement.get("sources") or []]
    if not cited:
        return "cites no passage"
    if len(cited) < MIN_SOURCES_PER_FINDING:
        return f"cites only {len(cited)} of the {MIN_SOURCES_PER_FINDING} passages it needs"
    not_retrieved = [label for label in cited if label not in sources]
    if not_retrieved:
        return f"cites passages that were not retrieved: {', '.join(not_retrieved)}"
    ticker = statement["ticker"].strip().upper()
    other_company = [label for label in cited if sources[label]["ticker"] != ticker]
    if other_company:
        return f"cites passages from another company's filing: {', '.join(other_company)}"
    # A model often puts quotation marks around a quote; the filing's text has none there.
    quote = _comparable((statement.get("quote") or "").strip().strip("\"'\u201c\u201d\u2018\u2019"))
    if not quote:
        return "gives no quote from the passages it cites"
    if not any(quote in _comparable(sources[label]["text"]) for label in cited):
        return "its quote is not in the passages it cites"
    in_passages = {number for label in cited for number in _figures(sources[label]["text"])}
    missing = [
        written for number, written in _figures(statement["finding"]).items() if number not in in_passages
    ]
    if missing:
        return f"states figures that are not in the passages it cites: {', '.join(missing)}"
    return None


def check_report(report: dict, sources: dict[str, dict]) -> list[dict[str, Any]]:
    """
    Check each finding and key risk in a report against the passages it cites.

    Returns one row for each, in the report's order: its ``kind`` (``finding`` or ``risk``),
    ``ticker``, ``finding``, ``quote``, the ``sources`` it cites (each label with
    :func:`describe_source`), ``status`` (``published`` or ``held_back``) and the ``reason`` it
    was held back, or None. The executive summary and the recommendations aren't checked.
    """
    rows = []
    for kind, statements in (("finding", report.get("company_findings")), ("risk", report.get("key_risks"))):
        for statement in statements or []:
            reason = unsupported_reason(statement, sources)
            labels = [source_label(label) for label in statement.get("sources") or []]
            rows.append(
                {
                    "kind": kind,
                    "ticker": statement["ticker"].strip().upper(),
                    "finding": statement["finding"],
                    "quote": statement.get("quote") or "",
                    "sources": [
                        {
                            "label": label,
                            "source": describe_source(sources[label]) if label in sources else None,
                        }
                        for label in labels
                    ],
                    "status": "held_back" if reason else "published",
                    "reason": reason,
                }
            )
    return rows
