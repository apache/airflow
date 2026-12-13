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
SEC 10-K financial analysis -- LlamaIndex RAG with live SEC EDGAR data.

Two production-shaped Dags that demonstrate a multi-company financial
research pipeline using real SEC 10-K filings fetched from the EDGAR
public API: one fetches and indexes filings on a schedule, the other
decomposes a comparison question at runtime and fans out retrieval via
Dynamic Task Mapping.

Filings are fetched from the SEC EDGAR public API (free, no auth
required) using stock ticker symbols.  Any US publicly-traded company
is supported -- configure via the ``tickers`` Dag parameter.

``example_llamaindex_10k_index`` (weekly schedule):

.. code-block:: text

    download_filings (@task, each company's latest 10-K from SEC EDGAR, saved as a file)
        -> load_filings  (DocumentLoaderOperator, mapped x N filings)
        -> check_filings (@task, checked against the 10-K spec, cut into its items)
        -> build_index   (LlamaIndexEmbeddingOperator, mapped x N filings, into one pgvector table)

``example_llamaindex_10k_analysis`` (manual trigger):

.. code-block:: text

    analyst_input     (HITLEntryOperator; Airflow 3.1+)
        -> get_question        (@task)
        -> get_tickers         (@task)
        -> decompose_question  (@task.llm, structured output)
        -> extract_sub_questions (@task)
        -> build_retrieval_kwargs (@task)
        -> retrieve             (LlamaIndexRetrievalOperator x N, DTM, hybrid search)
        -> collect_results      (@task, each passage labeled as a source)
        -> synthesize_report    (LLMOperator, UsageLimits + structured output with sources)
        -> format_report        (@task, keeps the findings their sources support)
        -> review_report        (ApprovalOperator; Airflow 3.1+)

**What this makes visible that a notebook hides:**

* The LLM decides how many sub-questions to create -- N is unknown at
  parse time, determined at runtime via Dynamic Task Mapping.
* Every filing's chunks go into one Postgres table with pgvector. Each retrieval
  searches only its company's chunks, through a ticker filter, and only one fiscal
  year's filing when the question names the year. Each is an independent task
  instance: if one fails, only that instance retries.
* Retrieval merges vector search with keyword search, so a passage that uses the
  question's exact words, such as a product or a line item, is found even when
  vector search ranks it low.
* Every finding in the report cites the passages it rests on, by company, fiscal
  year and item. A finding that cites no retrieved passage, or another company's,
  is held back from the findings and listed for the reviewer with the reason.
* Each filing has a ``document_id`` made from its CIK, form type and fiscal
  period end. Indexing a filing again replaces its chunks instead of adding a
  second copy, and a new year's filing is added beside the last one.
* The synthesis step's token budget (``UsageLimits``) and output schema
  (``AnalysisReport``) are auditable in XCom.
* On Airflow 3.1+, an analyst enters the question and reviews the report
  before it reaches the investment committee. Before 3.1, the question and
  tickers come from the Dag params and the report is left in XCom.
* Each filing is saved under the ``filings_path`` Dag param and parsed by
  ``DocumentLoaderOperator``. A filing already saved is not downloaded again,
  and one that cannot be parsed is skipped and listed in the loader's
  ``skipped_files`` XCom.
* Each filing is checked against ``filings_10k.spec.yaml`` before it is
  embedded. A filing without the required metadata or items is held back,
  with the reasons in the task log and in ``check_filings``' ``held_back``
  XCom, and its company keeps the chunks of its last filing that passed,
  instead of having the filing's cover pages indexed.

Before running:

1. Create an LLM connection ``pydanticai_default`` for synthesis and
   decomposition, and ``llamaindex_default`` for embedding and retrieval.
2. Install ``llama-index-vector-stores-postgres`` (on Airflow 2, with
   ``pgvector<0.5``, since later releases need SQLAlchemy 2), and create a
   Postgres connection ``pgvector_default`` to a database where the pgvector
   extension can be created. The first run creates the extension and the table.
3. Set the ``EDGAR_USER_AGENT`` environment variable to your name and email, or
   replace its default below (SEC requires a descriptive User-Agent header on all
   EDGAR API requests).
4. Run ``example_llamaindex_10k_index`` once to fetch and index the filings.
5. Trigger ``example_llamaindex_10k_analysis`` to run the query pipeline.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from pydantic import BaseModel
from pydantic_ai.usage import UsageLimits

from airflow.providers.common.ai.example_dags.document_spec import DocumentSpec
from airflow.providers.common.ai.example_dags.sec_edgar import check_filing, download_filing
from airflow.providers.common.ai.operators.document_loader import DocumentLoaderOperator
from airflow.providers.common.ai.operators.llamaindex_embedding import LlamaIndexEmbeddingOperator
from airflow.providers.common.ai.operators.llamaindex_retrieval import LlamaIndexRetrievalOperator
from airflow.providers.common.ai.operators.llm import LLMOperator
from airflow.providers.common.compat.sdk import AirflowFailException, BaseHook, Param, dag, task
from airflow.providers.common.compat.version_compat import AIRFLOW_V_3_1_PLUS

# Human-in-the-loop operators need Airflow 3.1+. Before that, the question comes from the Dag
# params and the report is left in XCom for the analyst to read.
if AIRFLOW_V_3_1_PLUS:
    from airflow.providers.standard.operators.hitl import ApprovalOperator, HITLEntryOperator

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

LLM_CONN_ID = "pydanticai_default"
LLAMAINDEX_CONN_ID = "llamaindex_default"
# The Postgres database, with the pgvector extension, that holds every filing's chunks, and the
# table they go in, which PGVectorStore creates as data_filings_10k. Both Dags open it with
# filings_store() below.
PGVECTOR_CONN_ID = "pgvector_default"
FILINGS_TABLE = "filings_10k"
# The embedding model, and the size of its vectors, which the table is created with.
EMBED_MODEL = "text-embedding-3-small"
EMBED_DIM = 1536
# Where filings are saved, one file per filing. Use object storage, such as
# "s3://aws_default@bucket/filings/10k", when tasks run on more than one machine.
FILINGS_PATH = "/opt/airflow/data/filings/10k"
DEFAULT_TICKERS = "AAPL,MSFT,UBER,LYFT,AMZN"
# The report keeps a finding only when it cites at least this many retrieved passages, all of
# them from the company the finding is about. Raise it to ask for more support.
MIN_SOURCES_PER_FINDING = 1

# What each filing must contain and carry before it is embedded, and where filings come from:
# the latest 10-K or 10-KT on SEC EDGAR. See document_spec.py and sec_edgar.py.
SPEC = DocumentSpec.load(Path(__file__).parent / "filings_10k.spec.yaml")

# SEC EDGAR requires a User-Agent header with your name and email on every request. Set the
# EDGAR_USER_AGENT environment variable, or replace the default here.
EDGAR_USER_AGENT = os.environ.get("EDGAR_USER_AGENT", "Apache Airflow Example dev@airflow.apache.org")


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


def unsupported_reason(finding: dict, sources: dict[str, dict]) -> str | None:
    """
    Say why the retrieved passages don't support a finding, or return None when they do.

    ``sources`` maps each label the model saw, such as ``S3``, to the passage's filing and item.
    A finding is supported when it cites at least ``MIN_SOURCES_PER_FINDING`` passages, each one
    retrieved, and each one from the finding's company.
    """
    cited = finding.get("sources") or []
    if not cited:
        return "cites no passage"
    if len(cited) < MIN_SOURCES_PER_FINDING:
        return f"cites only {len(cited)} of the {MIN_SOURCES_PER_FINDING} passages it needs"
    not_retrieved = [label for label in cited if label not in sources]
    if not_retrieved:
        return f"cites passages that were not retrieved: {', '.join(not_retrieved)}"
    ticker = finding["ticker"].strip().upper()
    other_company = [label for label in cited if sources[label]["ticker"] != ticker]
    if other_company:
        return f"cites passages from another company's filing: {', '.join(other_company)}"
    return None


# ---------------------------------------------------------------------------
# Structured output models
# ---------------------------------------------------------------------------

# [START 10k_structured_output]


class SubQuestion(BaseModel):
    """One sub-question targeting a specific company."""

    sub_question: str
    ticker: str
    # Set only when the question names a fiscal year; otherwise every indexed year is searched.
    fiscal_year: int | None = None


class DecomposedQuestion(BaseModel):
    """LLM-produced decomposition of the analyst's question."""

    sub_questions: list[SubQuestion]


class Finding(BaseModel):
    """One finding about a company, and the labels of the passages it rests on."""

    ticker: str
    finding: str
    sources: list[str]


class AnalysisReport(BaseModel):
    """Structured financial comparison report."""

    executive_summary: str
    company_findings: list[Finding]
    key_risks: list[str]
    recommendations: list[str]


# [END 10k_structured_output]

# ---------------------------------------------------------------------------
# System prompts
# ---------------------------------------------------------------------------

DECOMPOSE_SYSTEM_PROMPT = """\
You are a financial research assistant. Given a comparison question and a \
list of companies (identified by stock ticker), decompose it into specific \
sub-questions, one per company. Each sub-question should target information \
that would be found in the company's 10-K filing (Business, Risk Factors, \
MD&A, or the financial statements). Use the exact ticker symbol in the ``ticker`` field. \
Set ``fiscal_year`` only when the question names a fiscal year, and leave it empty otherwise."""

SYNTHESIS_SYSTEM_PROMPT = """\
You are a senior financial analyst. Given retrieval results from multiple \
companies' 10-K filings, synthesize a structured comparison report. \
Each passage starts with a source label in brackets, such as [S3]. Base every \
finding on the passages, cite specific data points from them, and list in the \
finding's ``sources`` the labels of the passages it rests on. A finding about a \
company must cite that company's passages. Leave out what the passages don't say."""

DEFAULT_QUESTION = (
    "Compare the risk factors and revenue trends across these companies. "
    "Which company faces the most concentrated risk and which shows the "
    "strongest growth trajectory?"
)

# =========================================================================
# DAG 1: Fetch and index filings (scheduled)
# =========================================================================


# [START example_llamaindex_10k_index]
@dag(
    schedule="@weekly",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    params={
        "tickers": Param(
            DEFAULT_TICKERS,
            type="string",
            description="Comma-separated stock tickers to fetch and index, one per company (e.g. AAPL,MSFT,UBER)",
        ),
        "filings_path": Param(
            FILINGS_PATH,
            type="string",
            description="Folder or object storage path where filings are saved, one file per filing",
        ),
    },
    tags=["example", "llamaindex", "10k"],
)
def example_llamaindex_10k_index():
    """
    Fetch 10-K filings from SEC EDGAR and add their chunks to one pgvector table.

    Runs weekly to pick up new filings. Each filing is embedded in its own mapped task,
    and replaces the chunks an earlier run added for it.

    Task graph::

        download_filings (@task, each company's latest 10-K from SEC EDGAR, saved as a file)
            -> load_filings  (DocumentLoaderOperator x N filings)
            -> check_filings (@task, checked against the 10-K spec, cut into its items)
            -> build_index   (LlamaIndexEmbeddingOperator x N filings, into one pgvector table)
    """

    # [START 10k_index_dtm]
    @task
    def download_filings(params: dict) -> list[dict]:
        # A ticker listed twice is fetched once.
        tickers = list(dict.fromkeys(t.strip().upper() for t in params["tickers"].split(",") if t.strip()))
        filings = [
            download_filing(ticker, params["filings_path"], SPEC, EDGAR_USER_AGENT) for ticker in tickers
        ]
        # Two tickers of one company, such as GOOG and GOOGL, share its 10-K and so its document_id,
        # and their tasks would replace each other's chunks.
        tickers_by_cik: dict[str, str] = {}
        for filing in filings:
            fields = filing["metadata_fields"]
            first = tickers_by_cik.setdefault(fields["cik"], fields["ticker"])
            if first != fields["ticker"]:
                # A setting to fix, which a retry would read the same way.
                raise AirflowFailException(
                    f"{first} and {fields['ticker']} are one company on SEC EDGAR (CIK {fields['cik']}), "
                    "which files one 10-K for both. List one of them in the tickers param."
                )
        return filings

    # One task per filing. A file that cannot be parsed is skipped and listed in the
    # ``skipped_files`` XCom; a stray byte that is not UTF-8 is replaced rather than failing it.
    load_filings = DocumentLoaderOperator.partial(
        task_id="load_filings",
        encoding_errors="replace",
        on_file_error="skip",
    ).expand_kwargs(download_filings())

    @task
    def check_filings(loaded: list[list[dict]], ti) -> list[dict]:
        result, held_back = [], []
        for documents in loaded:
            # A company whose filing was skipped or breaks the spec is left out, so it keeps the
            # chunks of its last filing that passed.
            if not documents:
                continue
            check = check_filing(documents, SPEC)
            if check.held_back:
                held_back += [
                    {
                        "ticker": documents[0]["metadata"].get("ticker"),
                        "file_name": file_name,
                        "reasons": reasons,
                    }
                    for file_name, reasons in check.held_back.items()
                ]
            else:
                for document in check.passed:
                    metadata = document["metadata"]
                    metadata["document_id"] = filing_id(metadata)
                    # The year the fiscal year ended, which is how most companies name it: Apple's
                    # fiscal 2025 ended on 2025-09-27. For filtering by year.
                    metadata["fiscal_year"] = int(metadata["fiscal_period_end"][:4])
                result.append({"documents": check.passed})
        # Why each filing was held back, to read without opening the task log.
        ti.xcom_push(key="held_back", value=held_back)
        return result

    LlamaIndexEmbeddingOperator.partial(
        task_id="build_index",
        embed_model=EMBED_MODEL,
        llm_conn_id=LLAMAINDEX_CONN_ID,
        vector_store=filings_store,
        chunk_size=512,
        chunk_overlap=50,
    ).expand_kwargs(check_filings(load_filings.output))
    # [END 10k_index_dtm]


# [END example_llamaindex_10k_index]

example_llamaindex_10k_index()


# =========================================================================
# DAG 2: Analyst query pipeline (on-demand)
# =========================================================================


# [START example_llamaindex_10k_analysis]
@dag(
    schedule=None,
    catchup=False,
    params={
        "tickers": Param(
            DEFAULT_TICKERS,
            type="string",
            description=(
                "Comma-separated stock tickers (must match indexed companies). Used only before "
                "Airflow 3.1; on 3.1+ the analyst enters them in Required Actions."
            ),
        ),
        "question": Param(
            DEFAULT_QUESTION,
            type="string",
            description=(
                "Financial comparison question. Used only before Airflow 3.1; "
                "on 3.1+ the analyst enters it in Required Actions."
            ),
        ),
    },
    tags=["example", "llamaindex", "10k"],
)
def example_llamaindex_10k_analysis():
    """
    Multi-company financial comparison via LLM-driven sub-question decomposition.

    An analyst submits a comparison question.  The LLM decomposes it into
    company-specific sub-questions (N decided at runtime), each sub-question
    retrieves its company's chunks from the pgvector table in parallel via
    Dynamic Task Mapping, and the results are synthesized into a structured
    report for human review.

    On Airflow 3.1+ the analyst enters the question and approves the report in the UI.
    Before 3.1 the question comes from the Dag params and the report is left in XCom.

    Task graph::

        analyst_input     (HITLEntryOperator, tickers + question; Airflow 3.1+)
            -> get_question        (@task)
            -> get_tickers         (@task)
            -> decompose_question  (@task.llm, structured output)
            -> extract_sub_questions (@task)
            -> build_retrieval_kwargs (@task)
            -> retrieve             (LlamaIndexRetrievalOperator x N, DTM, hybrid search)
            -> collect_results      (@task, each passage labeled as a source)
            -> synthesize_report    (LLMOperator, UsageLimits + AnalysisReport)
            -> format_report        (@task, keeps the findings their sources support)
            -> review_report        (ApprovalOperator; Airflow 3.1+)
    """

    # ------------------------------------------------------------------
    # Step 1: Analyst submits the comparison question via HITL.
    # ------------------------------------------------------------------
    # [START 10k_hitl_entry]
    analyst_response = None
    if AIRFLOW_V_3_1_PLUS:
        analyst_input = HITLEntryOperator(
            task_id="analyst_input",
            subject="Enter a 10-K comparison question",
            params={
                "tickers": Param(
                    DEFAULT_TICKERS,
                    type="string",
                    description="Comma-separated stock tickers to compare (must match indexed companies)",
                ),
                "question": Param(
                    DEFAULT_QUESTION,
                    type="string",
                    description="Financial comparison question across the selected companies",
                ),
            },
            response_timeout=timedelta(hours=1),
        )
        analyst_response = analyst_input.output
    # [END 10k_hitl_entry]

    @task
    def get_question(hitl_response: dict | None, **context) -> str:
        if hitl_response:
            return hitl_response["params_input"]["question"]
        return context["params"]["question"]

    question = get_question(analyst_response)

    @task
    def get_tickers(hitl_response: dict | None, **context) -> str:
        if hitl_response:
            return hitl_response["params_input"]["tickers"]
        return context["params"]["tickers"]

    tickers = get_tickers(analyst_response)

    # ------------------------------------------------------------------
    # Step 2: LLM decomposes the question into company-specific
    # sub-questions.  N is decided by the LLM at runtime -- this is the
    # dynamic adaptation that a static Dag cannot express.
    # ------------------------------------------------------------------
    # [START 10k_decompose]
    @task.llm(
        llm_conn_id=LLM_CONN_ID,
        system_prompt=DECOMPOSE_SYSTEM_PROMPT,
        output_type=DecomposedQuestion,
        # Push the structured output to XCom as a dict so the example runs on
        # every supported Airflow version (the model-instance form needs 3.3+).
        serialize_output=True,
    )
    def decompose_question(question: str, tickers: str) -> str:
        return (
            f"Decompose this question into company-specific sub-questions.\n"
            f"Available companies (by ticker): {tickers}\n\n"
            f"Question: {question}"
        )

    decomposed = decompose_question(question, tickers)
    # [END 10k_decompose]

    @task
    def extract_sub_questions(decomposed: dict) -> list[dict]:
        return decomposed["sub_questions"]

    sub_questions = extract_sub_questions(decomposed)

    # ------------------------------------------------------------------
    # Step 3: Map sub-questions to LlamaIndexRetrievalOperator kwargs.
    # Each sub-question searches only its company's chunks, and only one
    # fiscal year's filing when the question names the year. The model wrote
    # the ticker, and the operator refuses a filter value a store could
    # misread, such as one with a quote in it.
    # ------------------------------------------------------------------
    @task
    def build_retrieval_kwargs(sub_questions: list[dict]) -> list[dict]:
        retrieval_kwargs = []
        for sq in sub_questions:
            filters = {"ticker": sq["ticker"].strip().upper()}
            if sq.get("fiscal_year"):
                filters["fiscal_year"] = sq["fiscal_year"]
            retrieval_kwargs.append({"query": sq["sub_question"], "filters": filters})
        return retrieval_kwargs

    retrieval_kwargs = build_retrieval_kwargs(sub_questions)

    # ------------------------------------------------------------------
    # Step 4: Retrieve relevant chunks for each sub-question.
    # Dynamic Task Mapping fans out one LlamaIndexRetrievalOperator
    # per sub-question, each searching the company's chunks. Hybrid search
    # also searches the chunks' text for the sub-question's words, and merges
    # both lists by rank, so a passage that names a product or a line item is
    # found even when vector search ranks it low.
    # ------------------------------------------------------------------
    # [START 10k_dtm_retrieval]
    retrieval_results = LlamaIndexRetrievalOperator.partial(
        task_id="retrieve",
        embed_model=EMBED_MODEL,
        llm_conn_id=LLAMAINDEX_CONN_ID,
        vector_store=filings_store,
        top_k=5,
        hybrid_search=True,
        sparse_top_k=10,
    ).expand_kwargs(retrieval_kwargs)
    # [END 10k_dtm_retrieval]

    # ------------------------------------------------------------------
    # Step 5: Collect all retrieval results into a single context.
    # Mapped outputs preserve input order, so zip with sub_questions
    # re-associates each result with its company. Each passage gets a
    # source label, S1, S2, ..., that the report's findings cite, and
    # names its filing and item: a company's chunks come from every
    # year indexed for it.
    # ------------------------------------------------------------------
    @task
    def collect_results(sub_questions: list[dict], results: list[dict]) -> dict:
        sections: list[str] = []
        sources: dict[str, dict] = {}
        for sq, r in zip(sub_questions, results):
            passages = []
            for chunk in r["chunks"]:
                label = f"S{len(sources) + 1}"
                metadata = chunk["metadata"]
                sources[label] = {
                    key: metadata.get(key)
                    for key in ("ticker", "fiscal_year", "form_type", "section", "document_id")
                }
                passages.append(f"  [{label}] ({describe_source(sources[label])}) {chunk['text']}")
            sections.append(f"## {sq['ticker']} -- {sq['sub_question']}\n" + "\n".join(passages))
        return {"context": "\n\n".join(sections), "sources": sources}

    collected = collect_results(sub_questions, retrieval_results.output)

    # ------------------------------------------------------------------
    # Step 6: Synthesize a structured comparison report.
    # UsageLimits caps the token spend; output_type=AnalysisReport
    # enforces the Pydantic schema on the LLM response.
    # ------------------------------------------------------------------
    # [START 10k_synthesis]
    synthesize = LLMOperator(
        task_id="synthesize_report",
        llm_conn_id=LLM_CONN_ID,
        system_prompt=SYNTHESIS_SYSTEM_PROMPT,
        prompt="""\
Synthesize a cross-company financial comparison from these retrieval results.
Cite specific data points, and give each finding the labels of the passages it rests on.

{{ ti.xcom_pull(task_ids='collect_results')['context'] }}""",
        output_type=AnalysisReport,
        serialize_output=True,
        usage_limits=UsageLimits(
            request_limit=10,
            input_tokens_limit=50_000,
            output_tokens_limit=16_000,
        ),
    )
    # [END 10k_synthesis]
    collected >> synthesize

    # ------------------------------------------------------------------
    # Step 7: Format the structured report into readable text for the
    # human reviewer.  The LLM produced a dict (via output_type=
    # AnalysisReport with serialize_output); this task renders it as clean prose.
    # A finding is kept only when the passages it cites support it (see
    # unsupported_reason); the others are listed apart, with the reason.
    # ------------------------------------------------------------------
    @task
    def format_report(report: dict, collected: dict) -> str:
        sources = collected["sources"]
        lines = [f"# Executive Summary\n\n{report['executive_summary']}"]

        supported: list[dict] = []
        held_back: list[str] = []
        for written in report.get("company_findings") or []:
            finding = {**written, "ticker": written["ticker"].strip().upper()}
            reason = unsupported_reason(finding, sources)
            if reason:
                held_back.append(f"- {finding['ticker']}: {finding['finding']} ({reason})")
            else:
                supported.append(finding)

        if supported:
            lines.append("\n# Company Findings")
            for ticker in dict.fromkeys(finding["ticker"] for finding in supported):
                lines.append(f"\n## {ticker}")
                for finding in supported:
                    if finding["ticker"] == ticker:
                        lines.append(f"- {finding['finding']} [{', '.join(finding['sources'])}]")

        if report.get("key_risks"):
            lines.append("\n# Key Risks")
            for risk in report["key_risks"]:
                lines.append(f"- {risk}")

        if report.get("recommendations"):
            lines.append("\n# Recommendations")
            for rec in report["recommendations"]:
                lines.append(f"- {rec}")

        cited = dict.fromkeys(label for finding in supported for label in finding["sources"])
        if cited:
            lines.append("\n# Sources")
            for label in cited:
                lines.append(f"- {label}: {describe_source(sources[label])}")

        if held_back:
            lines.append("\n# Held Back")
            lines.append("These findings are not supported by the retrieved passages:")
            lines.extend(held_back)

        return "\n".join(lines)

    review_body = format_report(synthesize.output, collected)

    # ------------------------------------------------------------------
    # Step 8: Analyst reviews the report before it reaches the
    # investment committee.
    # ------------------------------------------------------------------
    # [START 10k_hitl_approval]
    if AIRFLOW_V_3_1_PLUS:
        ApprovalOperator(
            task_id="review_report",
            subject="Review 10-K comparison report before sharing",
            body=review_body,
            response_timeout=timedelta(hours=24),
        )
    # [END 10k_hitl_approval]


# [END example_llamaindex_10k_analysis]

example_llamaindex_10k_analysis()
