 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Compare companies' 10-K filings
===============================

An analyst wants to know which of several companies carries the most concentrated risk and
which is growing fastest, grounded in the filings rather than the model's memory. A weekly
Dag saves each company's latest 10-K from SEC EDGAR as a file, loads it with
``DocumentLoaderOperator``, checks it against a document spec, and indexes the items the
spec requires. An on-demand Dag has the model split the question per company, retrieves each
company's chunks in its own task so a failed retrieval retries alone, and writes a structured
report. On Airflow 3.1+, a human edits the
question on the way in and approves the report on the way out.

There are two variants: LlamaIndex operators with one pgvector table, or LangChain with FAISS.
Both split the question, retrieve per company and write a report. Only the LlamaIndex variant
searches one fiscal year's filing, cites sources, and checks the report's findings against the
passages they cite. Its index Dag also asks every filing the same questions, and writes the checked
answers and each company's quarterly numbers as tables.

What this demonstrates
----------------------

* :doc:`../operators/document_loader` -- one mapped task per filing parses its HTML. A
  filing saved by an earlier run is not downloaded again, and one that cannot be parsed is
  skipped and listed in the ``skipped_files`` XCom.
* ``filings_10k.py``, a module without Dags, holds what the LlamaIndex variant shares with any
  other Dag that uses its table: the pgvector
  store, the checks on a filing's revenue and on the report (``check_report``), and the tables'
  columns.
* :doc:`../operators/llamaindex_embedding` and
  :doc:`../operators/llamaindex_retrieval` -- add every filing's chunks to one Postgres table
  with pgvector on a schedule, replacing a filing's chunks when it is indexed again, and
  retrieve per sub-question on demand, filtered to the sub-question's company, and to one fiscal
  year when the question names it. Retrieval merges vector search with keyword search, so a
  passage that names a product or a line item is found even when vector search ranks it low.
* :doc:`../operators/llm` -- ``@task.llm`` with structured output for decomposition, and
  ``LLMOperator`` bounded by ``UsageLimits`` for synthesis.
* In the LlamaIndex variant, findings checked against the filings in plain Python: each retrieved passage gets a source
  label, and each finding and key risk in the report lists the labels it rests on and quotes
  one of those passages word for word. It is published only when the passages it cites were
  retrieved, are from its company, and hold its quote and every figure it states, apart from
  years; otherwise it is held back and listed for the reviewer with the reason. A finding that
  quotes "rose 14%" but says 18% is held back, and so is a rounded or converted figure, which is
  why the synthesis prompt asks for figures exactly as the passages write them. "$96 billion"
  doesn't match "$96 million", and 18% doesn't match "18 countries". An amount from a table can only
  be matched by its number, since a table gives its unit once, in a heading; a percentage needs its
  percent sign beside it, so one from a column that has the sign only in its heading is held back. A
  number written as part of a word or a range, such as "2.5x" or the 10 in "10-14%", or in words, such
  as "doubled", isn't checked. The check compares figures and quotes, not meaning, so the reviewer
  still reads each finding against its quote.
  ``MIN_SOURCES_PER_FINDING`` sets how many passages each needs, and ``MIN_QUOTE_WORDS`` how long its quote must be. The executive summary and the
  recommendations are not checked, and the report says so.
* :doc:`apache-airflow:authoring-and-scheduling/dynamic-task-mapping` -- the model decides
  how many sub-questions there are; the Dag maps over them at runtime.
* :doc:`apache-airflow-providers-standard:operators/hitl` -- ``HITLEntryOperator`` on the
  way in, ``ApprovalOperator`` on the way out (Airflow 3.1+).
* :doc:`../hooks/langchain` -- the LangChain variant does indexing and retrieval in plain
  ``@task`` functions over ``LangChainHook`` and FAISS.
* :doc:`../document_specs` -- a document spec, ``filings_10k.spec.yaml``, says what each filing
  must carry, which of its fields identify it, and which items (Business, Risk Factors, MD&A,
  Financial Statements, and Item 7A where a filing has it) it must contain. Its fields include the
  filing's revenue and net income, and its operating income where it gives one, which
  ``sec_edgar.py`` takes from SEC's company facts. A filing without its revenue or net income is kept
  and listed in ``check_filings``' ``noted`` XCom: companies tag revenue in different ways, and when a
  filing's tags disagree on the total, its revenue is left out, not guessed. A filing that breaks
  it is held back, with the reasons in the task log and in ``check_filings``' ``held_back``
  XCom, and its company keeps what was indexed from its last filing that passed instead of
  having the filing's cover pages indexed. Where filings come from is ``FORM_10K`` in
  ``sec_edgar.py``.

Run it
------

1. Install the provider with the LlamaIndex extra (or ``langchain`` for the other
   variant):

   .. code-block:: bash

       pip install "apache-airflow-providers-common-ai[openai,llamaindex]"

2. Create a ``llamaindex`` connection named ``llamaindex_default`` for embedding and
   retrieval (see :doc:`../connections/llamaindex`); ``pydanticai_default`` does
   decomposition and synthesis, and in the LlamaIndex variant answers the index Dag's questions.

3. For the LlamaIndex variant, install ``llama-index-vector-stores-postgres`` and create a
   Postgres connection named ``pgvector_default`` to a database where the pgvector extension
   can be created, such as one run from the ``pgvector/pgvector`` Docker image. The first run
   creates the extension and the ``data_filings_10k`` table (``PGVectorStore`` adds ``data_`` to
   the example's ``FILINGS_TABLE``). On Airflow 2, also install ``pgvector<0.5``: later
   releases need SQLAlchemy 2.

4. Set the ``EDGAR_USER_AGENT`` environment variable to your name and email, or replace its
   default in the example Dag. SEC requires a contact address on every EDGAR request. No API
   key is needed.

5. Run the indexing Dag once, then trigger the analysis:

   .. code-block:: bash

       airflow dags test example_llamaindex_10k_index
       airflow dags test example_llamaindex_10k_analysis

On Airflow 3.1+ the analysis run pauses at ``analyst_input``, where the analyst enters the
question and tickers, and at ``review_report``. Answer both from Required Actions in the UI
(see the note on :doc:`index`). The analysis Dag's params aren't used on 3.1+. On earlier
versions its question and tickers come from its params (``--conf '{"question": "..."}'``
with ``airflow dags test``), and the run finishes without the review step. The
``synthesize_report`` XCom holds the ``AnalysisReport``, and ``format_report``'s the text the
reviewer sees. In the LlamaIndex variant that is the findings and key risks their sources support, each with its quote, the
sources by company, fiscal year and item, and what was held back. ``format_report``'s
``checked_findings`` XCom has one row for each finding and key risk: its ticker, text, quote,
sources, status (``published`` or ``held_back``) and the reason it was held back.

The LlamaIndex Dags share the ``data_filings_10k`` table. Each chunk carries its filing's ticker,
and the analysis Dag searches only the sub-question's company, so index a ticker before
analyzing it. List one ticker per company: GOOG and GOOGL, for example, share one 10-K, and the
index Dag fails when both are listed. Every chunk of a filing also carries the
``document_id`` the spec builds from its domain and document type, the filer's CIK and the fiscal
period end, such as ``US Financials/10-K/0000320193/2025-09-27``:
indexing the filing again replaces its chunks, and the next year's filing is added beside it. The index Dag
fetches each company's latest 10-K; set its ``filings_per_company`` param to fetch more, such as
3 for the latest three fiscal years, so a question about an earlier year has a filing to search
from the first run. Each filing is checked on its own: when one year's is held back, the table
keeps that year's chunks from an earlier run, if there are any, and no other year stands in for it.
The LangChain variant keeps one FAISS index per ticker under
``INDEX_BASE_DIR``, from each company's latest 10-K.

Filings are saved under the index Dag's ``filings_path`` param, one file per filing at
``<CIK>/<accession number>/<document>``. The default is a local folder; when tasks run on more than one machine, use object storage, such as
``s3://aws_default@bucket/filings/10k``, so the task that loads a filing can read what the
task that saved it wrote.

The document spec
-----------------

Every filing is checked against this file before it is embedded. It says what each filing must
carry and contain, and builds each filing's ``document_id``. ``fiscal_year`` comes from each
filing's own fiscal period end, set when the filing is fetched. The format is in
:doc:`../document_specs`:

.. literalinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/filings_10k.spec.yaml
    :language: yaml
    :start-after: under the License.

Raise ``version`` when you change the rules. Every chunk records it as ``spec_version``, so a
company whose new filing is held back keeps chunks that say which version of the rules passed
them. The LlamaIndex index Dag leaves ``spec_version`` and the spec's other keys out of the text
it embeds, so a new version doesn't change every vector.

The indexing Dag
----------------

Both Dags open the pgvector table with ``filings_store``, from ``filings_10k.py``. The
operators call it when a task runs, so the connection isn't read each time the Dag file is
parsed:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/filings_10k.py
    :language: python
    :start-after: [START 10k_filings_store]
    :end-before: [END 10k_filings_store]

Weekly: one task saves the filings, one mapped ``DocumentLoaderOperator`` per filing parses
them, one task checks them against the spec, which gives each filing its ``document_id``, and one
mapped ``LlamaIndexEmbeddingOperator`` per filing adds the items to the pgvector table:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llamaindex_10k.py
    :language: python
    :start-after: [START example_llamaindex_10k_index]
    :end-before: [END example_llamaindex_10k_index]

A filing that meets the spec has one more check to pass in this Dag: the revenue SEC's company
facts give for its fiscal year must be in its Item 7, in millions, in thousands or in full. If it
isn't, the item may be cut in the wrong place, or the number may be another year's or another total,
so the filing is held back.

The same questions for every filing
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Once the filings are indexed, the Dag asks each of them the questions in ``QUESTIONS``:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llamaindex_10k.py
    :language: python
    :start-after: [START 10k_questions]
    :end-before: [END 10k_questions]

Retrieval and the model call are mapped over filings and questions, so each is a task of its own with
its own retries. Retrieval is filtered by ``document_id``, so an answer about fiscal 2025 can't rest on
the 10-K for 2024. ``check_answers`` publishes an answer on the same terms as a finding in the report,
and holds back the others with the reason, including a question the filing doesn't answer:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llamaindex_10k.py
    :language: python
    :start-after: [START 10k_answers]
    :end-before: [END 10k_answers]

Each run makes one model call for each filing and question, 25 with the default tickers, and asks
again about filings that haven't changed. Edit ``QUESTIONS`` to ask fewer, or run the Dag less often.

The tables
~~~~~~~~~~

The last task writes four CSV files under the ``tables_path`` param, a local folder by default or an
object storage path such as ``s3://aws_default@bucket/filings/10k-tables``:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - File
     - One row for each
   * - ``financials.csv``
     - Company, fiscal quarter and metric (revenue, operating income, net income) for the latest
       twelve quarters, in US dollars, with the report and the XBRL tag it comes from
   * - ``fiscal_calendars.csv``
     - Company: the months its fiscal quarters cover, and any numbers missing from ``financials.csv``
   * - ``filing_status.csv``
     - 10-K the run fetched: ``passed``, ``held_back`` or ``skipped``, and why
   * - ``findings.csv``
     - 10-K that passed and question: ``published``, with the answer, its quote and sources, or
       ``held_back``, with the reason and no answer

``ticker`` and ``fiscal_year`` join them; ``filing_status.csv`` and ``findings.csv`` also share
``accession_number``. A run replaces all four, so they cover the tickers and fiscal years of the latest
run that finished, and a run that fails leaves the last run's tables in place, unless it fails while
writing them. When every filing is held back, the tables are still written, to say so.

Read the quarterly numbers with three things in mind:

* They are as first reported, so a quarter restated in a later report keeps its first value.
* Companies don't report their fourth quarter on its own. It is worked out as the 10-K's year minus the
  first three quarters, and ``derived`` is ``True``.
* Fiscal quarters don't line up: Apple's first quarter ends in December, Microsoft's in September. To
  compare companies over the same months, use ``period_end``, not ``fiscal_quarter``.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llamaindex_10k.py
    :language: python
    :start-after: [START 10k_tables]
    :end-before: [END 10k_tables]

The analysis Dag
----------------

The output types come first. ``DecomposedQuestion`` is what the model returns from the
decomposition step, and ``AnalysisReport`` is what the reviewer approves:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llamaindex_10k.py
    :language: python
    :start-after: [START 10k_structured_output]
    :end-before: [END 10k_structured_output]

The Dag itself:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llamaindex_10k.py
    :language: python
    :start-after: [START example_llamaindex_10k_analysis]
    :end-before: [END example_llamaindex_10k_analysis]

Decomposition is the step to notice: the model returns a list and the Dag maps retrieval
over it, so the model decides at runtime how many tasks run, each with its own log and
retries. The model also sets a sub-question's ``fiscal_year`` when the question names one,
which limits its retrieval to that year's filing.

Adapting it
-----------

* Change ``DEFAULT_TICKERS``, or pass ``tickers`` as a param of the index Dag. The analysis
  Dag takes them as a param only before Airflow 3.1; on 3.1+ the analyst enters them. Any
  US-listed company works; EDGAR resolves the ticker.
* Replace ``download_filings`` with your own document source: save each document as a file
  and pass the metadata the spec requires as the loader's ``metadata_fields``. The spec check
  runs in ``check_filings``, so nothing unchecked is embedded. PDF and DOCX files work the same
  way as HTML once the provider's ``pdf`` or ``docx`` extra is installed, such as
  ``apache-airflow-providers-common-ai[openai,llamaindex,pdf]``. Without it, every
  ``load_filings`` task fails, even with ``on_file_error="skip"``: a missing extra is not a
  problem with the file.
* Edit ``filings_10k.spec.yaml`` to require other items, such as ``Item 1C. Cybersecurity``; the
  examples embed whichever items the spec requires. An item must be written out in the filing,
  under the Form 10-K's title or one the spec lists in ``other_titles``, or the whole filing is
  held back, unless the spec gives the item ``if_missing: keep``. An item that only points
  elsewhere is under ``min_section_chars``, so it holds the filing back too: some filers state Item 7A, on market risk, in one line that points into
  MD&A; NVIDIA's Item 8 is one sentence that points to statements printed under Item 15; and
  Intel names its items only in a cross-reference index. Some items are short even when written
  out: Lyft's Item 7A runs to 1,823 characters and Broadcom's to 1,460. Give such an item a
  minimum of its own with ``min_chars``, as the spec does for Item 7A, which it counts as
  ``"0-1"``: embedded where a filing has it written out, and no reason to hold a filing back
  where it doesn't.
* To fetch other EDGAR forms, pass ``download_filing`` an ``EdgarSource`` that names the forms
  and how EDGAR's fields fill each filing's metadata, and check them against a spec of their
  own. The 10-K spec covers the 10-K only: a 10-KT or a 10-K/A gets a spec of its own.
* To copy an example into your own Dags folder, copy ``filings_10k.spec.yaml`` next to it: the
  Dag reads the spec from its own folder. ``sec_edgar.py`` is imported from the provider, so copy
  it only to change it. The LlamaIndex Dags also import ``filings_10k.py``, which holds the
  table's name, the connection ID, ``MIN_SOURCES_PER_FINDING`` and ``MIN_QUOTE_WORDS``: to change
  one, copy that file too and import your copy in the Dag file.
* Tighten ``UsageLimits`` on ``synthesize_report`` to cap spend per run, and on ``answer_question`` to
  cap it per question.
* The LangChain build is ``example_langchain_10k.py`` (Dag ids ``example_langchain_10k_index``
  and ``example_langchain_10k_analysis``); it adds a ``langchain_default`` connection for
  embeddings.
