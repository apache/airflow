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

Where the filings' chunks are stored, how a filing's text is checked against the revenue SEC has for
it, how the statements in a report are checked against the passages they cite, and the tables the
index Dag writes. How a filing is identified is in the 10-K spec, ``filings_10k.spec.yaml``. This
module has no Dag, so a Dag can import it without building the example's Dags.
"""

from __future__ import annotations

import csv
import io
import re
from decimal import Decimal
from typing import Any, NamedTuple

from airflow.providers.common.ai.example_dags.sec_edgar import write_whole
from airflow.providers.common.compat.sdk import BaseHook, ObjectStoragePath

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
# The fewest words a statement's quote may have: a word or two, such as "Services", is in many
# passages whatever the statement says.
MIN_QUOTE_WORDS = 4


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


# [END 10k_filings_store]


# The tables the index Dag writes, each to <name>.csv, and their columns.
TABLES = {
    # One row per company, fiscal quarter and metric, in US dollars, as first reported.
    "financials": [
        "ticker",
        "company",
        "fiscal_year",
        "fiscal_quarter",
        "period_start",
        "period_end",
        "metric",
        "value",
        "derived",
        "xbrl_tag",
        "form_type",
        "accession_number",
        "filing_date",
    ],
    # One row per company: the months its fiscal quarters cover, and the numbers it doesn't have.
    "fiscal_calendars": [
        "ticker",
        "company",
        "q1_months",
        "q2_months",
        "q3_months",
        "q4_months",
        "first_quarter",
        "latest_quarter",
        "missing",
    ],
    # One row per 10-K: passed, held_back or skipped, and why.
    "filing_status": [
        "ticker",
        "company",
        "form_type",
        "fiscal_year",
        "fiscal_period_end",
        "filing_date",
        "accession_number",
        "status",
        "reason",
    ],
    # One row per 10-K that passed and question: published or held_back, and why.
    "findings": [
        "ticker",
        "fiscal_year",
        "accession_number",
        "document_id",
        "question",
        "status",
        "answer",
        "quote",
        "sources",
        "reason",
    ],
}


def write_table(folder: str, name: str, rows: list[dict[str, Any]]) -> None:
    """Write one of :data:`TABLES` as ``<folder>/<name>.csv``, replacing the last run's."""
    text = io.StringIO()
    writer = csv.DictWriter(text, TABLES[name], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    write_whole(ObjectStoragePath(folder) / f"{name}.csv", text.getvalue().encode())


def get_revenue_mismatch(documents: list[dict]) -> str | None:
    """
    Say why a filing's text doesn't match its revenue, or return None when it does.

    ``documents`` are a filing's items, each carrying the ``revenue`` SEC's company facts give for
    its fiscal year. That number must be in Item 7, where management explains it, written in
    millions, in thousands or in full. When it isn't, the text may be cut wrong, or the number may be
    another year's or another total. A filing without a revenue, which the spec notes, has nothing to
    compare.
    """
    revenue = documents[0]["metadata"].get("revenue")
    if revenue is None:
        return None
    written = [f"{revenue / 1e6:,.0f}", f"{revenue / 1e6:,.1f}", f"{revenue / 1e3:,.0f}", f"{revenue:,.0f}"]
    # The whole number: 6,316 is not in 16,316 or in 6,316,261.
    pattern = re.compile(rf"(?<![\d,.])(?:{'|'.join(map(re.escape, written))})(?![\d]|[,.]\d)")
    item_7 = [doc["text"] for doc in documents if doc["metadata"]["section"].startswith("Item 7.")]
    if any(pattern.search(text) for text in item_7):
        return None
    return f"its revenue in SEC's company facts, ${revenue:,.0f}, is not in Item 7"


def label_passages(chunks: list[dict], sources: dict[str, dict]) -> list[str]:
    """
    Give each retrieved passage a source label, ``S1``, ``S2``, ..., for a model to cite.

    Returns each passage as the model reads it, with its label, filing and item, and adds it to
    ``sources`` under its label, to check later what the model wrote from it.
    """
    passages = []
    for chunk in chunks:
        label = f"S{len(sources) + 1}"
        sources[label] = {
            "text": chunk["text"],
            **{
                key: chunk["metadata"].get(key)
                for key in ("ticker", "fiscal_year", "form_type", "section", "document_id")
            },
        }
        passages.append(f"[{label}] ({describe_source(sources[label])}) {chunk['text']}")
    return passages


def describe_source(source: dict) -> str:
    """Name a retrieved passage's filing and item, such as ``AAPL fiscal 2025 10-K, Item 7. ...``."""
    return f"{source['ticker']} fiscal {source['fiscal_year']} {source['form_type']}, {source['section']}"


def normalize_source_label(label: str) -> str:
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


def _normalize_text(text: str) -> str:
    """Write text the way quotes are compared: plain quotation marks and dashes, single spaces, any case."""
    return " ".join(text.translate(_PLAIN_PUNCTUATION).split()).casefold()


# An item's number names a part of the filing, not a figure: every passage's heading has one.
# Some filings write it in capitals.
_ITEM_NUMBER = re.compile(r"\bItem\s+\d{1,2}[A-C]?\b(?!\s*%|[.,]\d)", re.IGNORECASE)

# A figure in a statement or a passage, with its unit when one follows it: "14%", "96.2 billion",
# "$1.2bn", "18-percent", or a percentage laid out in the cells of one table row, "| (2 | )% |". A
# single letter after a space is a unit only for an amount in dollars: "$1.2 B", but not "5 K runs".
# Not a number inside a word or a name, such as the 3 in "S3", the 10 in "10-K", the 19 in
# "COVID-19", the 401 in "401(k)" or the 12 in "Rule 12b-2". Nor a number joined to a word or a
# range by other text, such as "2.5x" or the 10 in "10-14%": those are not checked.
_FIGURE = re.compile(
    r"""(?P<dollars>\$\s?)?(?<![\w.])(?<![a-z]-)
    (?P<number>\d[\d,]*(?:\.\d+)?)
    (?:
        (?:-|(?:[^\S\n]|[|)])*)(?P<percent>%|percent(?:age[\s-]+points?)?\b)
        | (?:-|\s*)(?P<word>thousand|million|billion|trillion)\b
        | (?P<suffix>\s?(?:bn|mn|tn)|(?(dollars)\s?)[kmbt])(?![\w&-])
        | (?![\w-]|[.,]\d|\([a-z]\))
    )""",
    re.IGNORECASE | re.VERBOSE,
)
_SUFFIXES = {
    "k": "thousand",
    "m": "million",
    "mn": "million",
    "b": "billion",
    "bn": "billion",
    "t": "trillion",
    "tn": "trillion",
}


class _Figure(NamedTuple):
    number: Decimal
    # "%", "thousand", "million", "billion" or "trillion", or None when the text gives none.
    unit: str | None
    # How the text writes it, for the reason a statement is held back.
    written: str


def _extract_figures(text: str) -> list[_Figure]:
    """
    Return the figures in a text; ``1,234.0`` and ``1234`` are the same number.

    Years, such as 2025, are left out: a statement names the fiscal year its passages are from,
    which a passage need not repeat.
    """
    figures = []
    for match in _FIGURE.finditer(_ITEM_NUMBER.sub(" ", text)):
        digits = match["number"].rstrip(",")
        number = Decimal(digits.replace(",", ""))
        unit = None
        if match["percent"]:
            unit = "%"
        elif match["word"]:
            unit = match["word"].lower()
        elif match["suffix"]:
            unit = _SUFFIXES[match["suffix"].strip().lower()]
        elif number == number.to_integral_value() and 1900 <= number <= 2100 and "," not in digits:
            continue
        figures.append(_Figure(number, unit, " ".join(match.group().split()).rstrip(",")))
    return figures


def _is_same_figure(stated: _Figure, in_passage: _Figure) -> bool:
    """
    Whether a passage's figure is the one a statement gives.

    A percentage matches only a percentage, and a number that isn't one never does. "96 billion"
    doesn't match "96 million", but matches a 96 with no unit: a table gives its unit once, in a
    heading the passage may not hold.
    """
    if stated.number != in_passage.number:
        return False
    if stated.unit == in_passage.unit:
        return True
    if "%" in (stated.unit, in_passage.unit):
        return False
    return stated.unit is None or in_passage.unit is None


def _get_cited_labels(statement: dict) -> list[str]:
    """Return the labels a statement cites, each once, however the model wrote them."""
    labels = (normalize_source_label(label) for label in statement.get("sources") or [])
    return list(dict.fromkeys(label for label in labels if label))


def get_unsupported_reason(statement: dict, sources: dict[str, dict]) -> str | None:
    """
    Say why the retrieved passages don't support a statement, or return None when they do.

    ``statement`` is a finding or a key risk from the report: a ``ticker``, the labels of the
    passages it cites in ``sources``, and a ``quote`` copied from one of them. ``sources`` maps
    each label the model saw, such as ``S3``, to that passage's text, filing and item. A
    statement is supported when it cites at least ``MIN_SOURCES_PER_FINDING`` passages, each one
    retrieved and from the statement's company, its quote of at least ``MIN_QUOTE_WORDS`` words is
    in one of them, and every figure it states, apart from years, is in one of them too: a
    statement that quotes "net sales rose 15%" but says 18% is held back. The check matches
    figures and quotes, not meaning: a statement can still misread a passage it quotes.
    """
    cited = _get_cited_labels(statement)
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
    quote = _normalize_text((statement.get("quote") or "").strip().strip("\"'\u201c\u201d\u2018\u2019"))
    if not quote:
        return "gives no quote from the passages it cites"
    if len(re.findall(r"\w+", quote)) < MIN_QUOTE_WORDS:
        return f"its quote is shorter than {MIN_QUOTE_WORDS} words"
    if not any(quote in _normalize_text(sources[label]["text"]) for label in cited):
        return "its quote is not in the passages it cites"
    in_passages = [figure for label in cited for figure in _extract_figures(sources[label]["text"])]
    missing = [
        stated.written
        for stated in _extract_figures(statement["finding"])
        if not any(_is_same_figure(stated, figure) for figure in in_passages)
    ]
    if missing:
        return f"states figures that are not in the passages it cites: {', '.join(dict.fromkeys(missing))}"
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
            reason = get_unsupported_reason(statement, sources)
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
                        for label in _get_cited_labels(statement)
                    ],
                    "status": "held_back" if reason else "published",
                    "reason": reason,
                }
            )
    return rows
