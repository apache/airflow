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

.. _howto/document-specs:

Document specs
==============

.. meta::
    :description: Check loaded documents against a YAML or JSON spec before they are embedded: the fields each must carry, the fields that identify it, and the sections it must contain.

.. note::

    Experimental: this can change or be removed in a minor release of this provider.
    See :ref:`howto/stability`.

A document spec says what a valid document of one type carries and contains: its fields, the
fields that identify it, the sections it must contain and how to find them, and the languages
it may be written in. It is a YAML or JSON file kept beside the Dag, so the rules for a 10-K,
a court ruling or a building regulation live in one place instead of in Python.

:class:`~airflow.providers.common.ai.document_spec.DocumentSpec` loads a spec, and its
``check()`` method checks the documents :doc:`operators/document_loader` loads, before they
are embedded. The check returns what it found in each document, so the task decides what to
log, report or fail on. :doc:`use_cases/compare_10k_filings` uses it for SEC filings.

A spec file
-----------

The 10-K example's spec:

.. literalinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/filings_10k.spec.yaml
    :language: yaml
    :start-after: under the License.

At the top: the ``document_type``, the spec's own ``version``, and optionally a ``domain``
that groups related types, such as ``US Financials`` for the 10-K and 10-Q, and a ``description``.
Every document that passes carries ``document_type``, ``spec_version`` and ``domain`` in its
metadata, so one vector store can hold several types and every chunk records the rules that
passed it. Raise ``version`` when the rules change.

Fields
------

``fields`` names what each document carries in its metadata. Each field has:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Key
     - Meaning
   * - ``datatype``
     - ``String`` (the default), ``Integer``, ``Decimal``, ``Date`` or ``Url``. These are
       Apache Ossie's names, with ``Url`` added.
   * - ``count``
     - How many values the field takes: ``"1"`` (the default), ``"0-1"`` (optional), ``"1+"``
       (one or more) or ``"0+"``, and in general ``"N"``, ``"N+"`` or ``"N-M"``. A list in the
       metadata is several values.
   * - ``allowed``, ``pattern``, ``range``
     - The values allowed; a regular expression the value must match, such as ``'^\d{10}$'``
       for a CIK; the smallest and largest value, as ``{min: 1, max: 999}``. A value that
       breaks one of these doesn't count toward the field's count.
   * - ``when``
     - The count applies only when other fields have one of the listed values, such as
       ``{state: [Accepted, Completed]}``; otherwise the field is optional.
   * - ``default``, ``default_from``
     - The value a document without the field gets, as given, or from another metadata key.
   * - ``from``, ``part``, ``year_end``
     - Work the field out from a date field when the document doesn't carry it: its ``year``,
       or its ``fiscal_year`` for the fiscal year end in field ``year_end``, written as SEC
       EDGAR writes it, such as ``"0927"``. The fiscal year is the year the period ends, plus one
       when it ends after the fiscal-year-end month; an end in a month's first week counts as
       the month before, for 52/53-week years.
   * - ``if_missing``
     - ``keep`` or ``hold_back``; see below.
   * - ``param``, ``description``
     - Make a Dag param of the field with
       :meth:`~airflow.providers.common.ai.document_spec.DocumentSpec.params`, with the
       field's description.

Identifying a document
----------------------

``primary_key`` names the fields that identify a document, and ``document_id`` builds its ID
from them, such as ``"{cik}/{form_type}/{fiscal_period_end}"``. Every passed document and
chunk carries the ID, and :doc:`operators/llamaindex_embedding` replaces a document's chunks
by it, so loading a document again replaces its chunks instead of adding a second copy. The ID
must be unique across everything in one vector store. ``unique_keys`` names other fields, or
groups of fields, that each identify a document too, such as a filing's accession number.

The check groups pages into documents by their primary key, so the pages of one PDF, or the
files of one filing, are checked and passed together. Pages whose key can't be read yet are
grouped by the file they came from.

Sections
--------

``sections`` lists the sections a document contains, in order. Each has a ``title`` and
optionally ``other_titles``, the other titles writers give it; a ``count``; a ``min_chars``;
``if_missing``; and ``when``. A section counts only where its text is at least ``min_chars``
long, or the spec's ``min_section_chars``, so a table of contents line or a one-line pointer
doesn't count. Where a heading appears more than once, as in a table of contents, the longest
text is taken.

A section is found by its heading, at the start of a line or of a table row, in any case and
spacing, with either kind of apostrophe:

* **Numbered sections**, such as a 10-K's items, have an ``item``, and the spec's
  ``section_headings`` says how their headings start: ``start`` is a regular expression with
  ``{item}`` where the item goes, and ``next`` matches any numbered heading, which ends the
  section before it.
* **Sections without numbers** are found by title. The title must end a short heading line,
  after at most three words, one of them with a digit or ending in a colon, such as
  ``1. Kapitel:``, ``Chapitre 6`` or ``Titolo sesto:``. Each language numbers its headings its own
  way, so the rule names no words. Such a section runs to the next heading of any section the
  spec names.

With ``by_section=True``, a document that passes becomes one document per section found, with
the metadata its pages share and the section's heading as ``section``.

Languages
---------

``languages`` lists the languages documents may be written in, as BCP 47 tags such as ``en``
or ``de-CH``. A section's ``title`` and ``other_titles`` can then map each language to its
titles:

.. code-block:: yaml

    languages: [de, fr, it]
    fields:
      sr_number: {pattern: '^\d{3}(\.\d+)*$'}
      consolidation_date: {datatype: Date}
    primary_key: [sr_number, consolidation_date, language]
    document_id: "{sr_number}/{consolidation_date}/{language}"
    sections:
      - title: {de: Schlussbestimmungen, fr: Dispositions finales, it: Disposizioni finali}

Each document's language goes in its metadata: the language the loader recorded, else the
spec's only language, else the language whose section titles matched. A language the spec
doesn't list is a problem, and the document is kept. A type whose documents come in several
languages puts ``language`` in its primary key, so a translation is a document of its own and
doesn't replace the original's chunks.

When something is missing
-------------------------

Real documents miss things their own rules require, so by default the check keeps the
document and records the problem:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Missing
     - Default
   * - A primary-key field
     - Held back: without it there is no ``document_id``.
   * - Any other field
     - Kept, with the field's ``default`` if the spec gives one.
   * - A section
     - Kept, without that section.

``if_missing: hold_back`` or ``if_missing: keep`` changes that for one field or section. The
10-K spec holds a filing back without one of its four required items: every 10-K has them, so
a missing one has meant the reader got the filing wrong. Too many values, or a section that
appears more often than its count allows, is reported and never holds a document back.

Checking documents
------------------

.. code-block:: python

    from airflow.providers.common.ai.document_spec import DocumentSpec

    SPEC = DocumentSpec.load(Path(__file__).parent / "filings_10k.spec.yaml")


    @task
    def check_filings(loaded: list[list[dict]]) -> list[dict]:
        result = []
        for documents in loaded:
            check = SPEC.check(documents, by_section=True)
            for held_back in check.held_back:
                log.warning("Held back %s: %s", held_back.file_name, [p.message for p in held_back.problems])
            if check.passed:
                result.append({"documents": check.passed})
        return result

``check()`` logs nothing. It returns a
:class:`~airflow.providers.common.ai.document_spec.SpecCheck`:

* ``passed``: the documents to embed, with the spec's metadata added: ``document_type``,
  ``spec_version``, ``document_id``, ``domain`` and ``language`` where the spec has them, and
  any field it works out or defaults. They carry the text, so at scale embed them in the same
  task, or write them to object storage, rather than return them through XCom.
* ``results``: one per document, with its ``document_id``, ``file_name``, ``language``,
  whether it ``passed``, the length of each section found, and its ``problems``.
* ``summary``: documents checked, passed and held back, and problems by kind.

Each problem keeps its parts, so a later task can count, report or alert on them without
reading the message: its ``kind`` (``count``, ``value_datatype``, ``value_not_allowed``,
``value_pattern``, ``value_range``, ``short_section`` or ``language``), what it is ``about``, a
``message`` such as "Item 8. Financial Statements and Supplementary Data has 207 characters,
fewer than 2000", what was ``found`` and ``expected``, and whether it ``holds_back`` the
document.

Dag params from a spec
----------------------

``SPEC.params(ticker="AAPL,MSFT")`` returns a Dag param for each field marked ``param: true``,
with the field's data type and description and the default given, so the description is
written once:

.. code-block:: python

    @dag(params={**SPEC.params(ticker="AAPL,MSFT,UBER"), "filings_path": Param(FILINGS_PATH)})
    def index_filings(): ...

YAML or JSON, and checking specs in CI
--------------------------------------

A spec file ending in ``.json`` is read as JSON, and any other as YAML. A key repeated in a
mapping is refused, as is a key the format doesn't have, so a misspelled rule fails to load
instead of turning a check off silently. ``count: 1`` is read as ``"1"``.

``DocumentSpec.model_json_schema(by_alias=True)`` gives the format's JSON Schema, for editors
and for checking specs in CI. A JSON spec can name its schema in a top-level ``$schema`` key. A
test that loads each spec catches a broken one before a Dag does:

.. code-block:: python

    @pytest.mark.parametrize("path", sorted(Path("dags").glob("**/*.spec.yaml")))
    def test_spec_loads(path):
        DocumentSpec.load(path)

Not yet
-------

* The numbers a document must report, such as a filing's revenue, and documents a document
  relates to, such as a 10-K's 10-Qs, are planned for the spec format.
* Sections are found in text. When parsers report headings, a section will be matched against
  them first.
