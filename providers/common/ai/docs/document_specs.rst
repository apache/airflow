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
fields that identify it, the sections it must contain and how to find them, the documents it
relates to, and the languages it may be written in. It is a YAML or JSON file kept beside the Dag, so the rules for a 10-K,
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

At the top: the ``domain``, the family of document types, such as ``US Financials`` for the
10-K and 10-Q; the ``document_type``; the spec's own ``version``; and optionally a
``description``. The domain and the document type start every document's ID (see below), so
neither can be empty or hold a ``/``. Every document that passes carries ``spec_document_type``, ``spec_version`` and ``spec_domain``
in its metadata, so every chunk records the rules that passed it; the ``spec_`` prefix keeps them
apart from any key of the document's own. Raise ``version`` when the rules change. Leave these
keys, and ``language``, out of the text an embedding step embeds, as the LlamaIndex 10-K example
does with ``excluded_metadata_keys``: embedded, a new version would change every vector.

Fields
------

``fields`` names what each document carries in its metadata. Each field has:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Key
     - Meaning
   * - ``datatype``
     - Required: ``String``, ``Integer``, ``Decimal``, ``Date`` or ``Url``. These are Apache
       Ossie's names, with ``Url`` added. NaN and infinity are not numbers.
   * - ``count``
     - How many values the field takes: ``"1"`` (the default), ``"0-1"`` (optional), ``"1+"``
       (one or more) or ``"0+"``, and in general ``"N"``, ``"N+"`` or ``"N-M"``, with the
       minimum no larger than the maximum. A list in the metadata is several values, and an
       empty string is no value.
   * - ``allowed``, ``pattern``, ``range``
     - The values allowed; a regular expression the value must match, such as ``'^\d{10}$'``
       for a CIK; the smallest and largest value, as ``{min: 1, max: 999}``. A value that
       breaks one of these doesn't count toward the field's count.
   * - ``when``
     - The field applies only when other fields have one of the listed values, such as
       ``{state: [Accepted, Completed]}``; otherwise it is optional and gets no default.
   * - ``default``, ``default_from``
     - The value a document without the field gets, whatever the field's count, as given, or
       from another metadata key. A default must meet the field's own rules: a ``default`` is
       checked when the spec loads, and a value from ``default_from`` as the document's own
       would be. A field in the primary key, or with ``if_missing: hold_back``, can't have one.
   * - ``if_missing``
     - ``keep`` or ``hold_back``; see below.
   * - ``description``
     - What the field holds.

Identifying a document
----------------------

``primary_key`` names the fields that identify a document. Every document needs one value of
each, so each has a count of ``"1"`` and no ``when``. A document's ID is the spec's ``domain``
and ``document_type``, then the primary key's values, joined with ``/``, such as
``US Financials/10-K/0000320193/2025-09-27``. A ``/`` or ``%`` in a value is percent-encoded
(``%2F``, ``%25``), so a court ``Delhi High Court/Civil`` with case ``1234`` and a court ``Delhi
High Court`` with case ``Civil/1234`` get different IDs. Every passed document and chunk carries
the ID, and :doc:`operators/llamaindex_embedding` replaces a document's chunks by it, so loading a
document again replaces its chunks instead of adding a second copy. Since the ID starts with the
domain and document type, documents of several domains and types can share a store; renaming
either changes every ID, so the store needs indexing again. A document whose ID can't be built
is held back.

``source_ids`` names the fields that identify the document's record in the system it came from,
such as a filing's SEC accession number, or the number a court gives a ruling when it
publishes it. Several documents may share one, such as the translations of a ruling or a
filing's exhibits, so a source ID isn't a key of the document. The Dag matches data from the
source on it, as the 10-K examples match each filing's reported numbers.

The check groups pages into documents by their primary key, so the pages of one PDF, or the
files of one filing, are checked and passed together. Pages whose key can't be read yet are
grouped by the file they came from.

Sections
--------

``sections`` lists the sections a document contains, in order. Each has a ``title``; an ``item``,
its number, such as ``"1A"``, when it has one; and optionally ``other_titles``, the other titles
writers give it; a ``count``; a ``min_chars``; ``if_missing``; and ``when``. A section counts only
where its text is at least ``min_chars`` long, or the spec's ``min_section_chars``, which a spec
with sections must set, so a table of contents line or a one-line pointer doesn't count. Where a section can appear only once (a count of ``"1"`` or ``"0-1"``) and its
heading appears more than once, as in a table of contents, the longest text is taken. With a
larger count, every match long enough to count is kept.

A numbered section is found by its number and title, at the start of a line or of a table row, in any
case and spacing, with either kind of apostrophe. The spec's ``section_headings`` says how the
headings start: ``start`` is a regular expression with ``{item}`` where the number goes, and
``next`` matches any numbered heading, which ends the section before it. A section's name in
results and on its chunks starts with ``label``, such as ``"Article {item}"``; when ``start`` is
plain text, as the 10-K's ``"Item {item}"`` is, ``start`` is the label, so Item 1A is named
"Item 1A. Risk Factors". A document in which none of the spec's sections is found is held back:
it would pass with nothing to embed.

A section without an ``item``, such as an AIP's Motivation, is found by its title on a heading
line of its own: a Markdown heading, such as ``## Motivation``, or, in a text that doesn't mark that
heading, a line that holds only the title. Up to three words of numbering may come first, as in
``1. Kapitel:`` or ``Chapitre 6``. It ends at the next heading the spec names, or, under a
Markdown heading, at the next one of its level or a higher one, if that comes first. So in Markdown
a section keeps its own subheadings and ends where the author starts another, whether or not the
spec names it. In plain text only a heading the spec names ends it, so a section can take in the
ones after it: where a page has real headings, write them the Markdown way when you read it. A ``#``
line inside a fenced code block is not a heading. The spec for Airflow Improvement Proposals finds
its sections this way:

.. literalinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/aip.spec.yaml
    :language: yaml
    :start-after: under the License.

With ``by_section=True``, a document that passes becomes one document per section found, with
the metadata its pages share and the section's heading as ``section``.

Related documents
-----------------

``related`` names the other documents a document relates to, each under a name for the relation.
Declare a link from one side: a 10-Q names its 10-K, and the 10-K doesn't list its 10-Qs. Each has:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Key
     - Meaning
   * - ``document_type``
     - Required: the other document's type.
   * - ``kind``
     - ``cites``, ``part_of`` or ``superseded_by``: how this document relates to the other. It is a
       label in the results.
   * - ``match``
     - This document's fields mapped to the other's, such as ``{umbrella_aip: aip_number}``. A field
       with several values names a document for each.
   * - ``cited_as``
     - Regular expressions for how the text cites the other document. Their named groups are its
       fields, as in ``AIP-(?P<aip_number>\d+)``. A space matches any spacing.
   * - ``in_section``
     - Look for citations only in this section, by its ``item``, or its ``title`` when it has none.
       The section is searched even when it is too short to count.
   * - ``count``
     - How many documents it should name; ``"0+"`` by default. A wrong count is reported and never
       holds the document back.
   * - ``description``
     - What the relation means.

A relation needs ``match``, ``cited_as`` or both. With both, a citation's fields and the matched
ones together say which document it is. A 10-Q points to the last 10-K's risk factors by its date:

.. code-block:: yaml

    related:
      last_annual_report:
        document_type: 10-K
        kind: cites
        match: {cik: cik}
        cited_as: ['Form 10-K for the fiscal year ended (?P<fiscal_period_end>[A-Z][a-z]+ \d{1,2}, \d{4})']

Each result lists the documents found as ``related``: the relation, its ``kind``, the
``document_type``, the citation as written, and ``values``, the fields that pick the other document
out, here ``{"cik": "0000320193", "fiscal_period_end": "2025-09-27"}``. A cited value is read as this
spec's field of the same name: an ``Integer`` as a number, and a ``Date`` such as September 27, 2025
as ``2025-09-27``. Each document is listed once per relation, and a document that names itself is
left out. The check doesn't look for the others in the store: a filter on ``values``, with the type
as ``spec_document_type``, finds the ones that have been loaded.

Languages
---------

``languages`` lists the languages documents may be written in, as BCP 47 tags such as ``en``
or ``de-CH``. Each document's language goes in its metadata: the language the loader or the Dag
recorded, else the spec's only language. A document in a language the spec doesn't list is
held back, so a German page doesn't go into an English index.

A type whose documents come in several languages puts ``language`` in its primary key, so a
translation is a document of its own and doesn't replace the original's chunks; a document whose
language isn't recorded is then held back. Its sections list each language's titles in
``other_titles`` and keep one name, their ``title``, in every language:

.. code-block:: yaml

    languages: [de, fr, it]
    fields:
      sr_number: {datatype: String, pattern: '^\d{3}(\.\d+)*$'}
      consolidation_date: {datatype: Date}
    primary_key: [sr_number, consolidation_date, language]
    sections:
      - item: "1"
        title: Purpose
        other_titles: [Zweck, But, Scopo]
    section_headings: {start: "Art. {item}", next: "Art. \\d+[a-z]?"}
    min_section_chars: 100

When something is missing
-------------------------

A document without something the spec requires, a count of at least one, is held back by default,
with the reason:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Missing
     - Default
   * - A primary-key field
     - Held back: without one value of it there is no ``document_id``.
   * - Any other required field
     - Held back, or kept with the field's ``default`` if the spec gives one. The result then has
       a problem of kind ``defaulted``, which never holds a document back.
   * - A required section
     - Held back.
   * - A related document
     - Kept: the other document is often not loaded yet.
   * - Every section
     - Held back: there is nothing to embed.
   * - A language the spec lists (the document is in another)
     - Held back.
   * - Anything optional, such as a count of ``"0-1"``
     - Kept, and not a problem.

A field whose only values break its rules counts as missing. ``if_missing: keep`` on a field or
section keeps a document without it and records the problem, for a rule that real documents often
miss. A primary-key field can't have it. The AIP spec keeps an AIP without its Considerations, and
the 10-K spec a filing without its revenue or net income, since the text is still good. A 10-K
without one of its four required items is held back: every 10-K has them, so a missing one has
meant the reader got the filing wrong. Too many values, or a
section that appears more often than its count allows, is reported and doesn't hold a document
back, except in a primary-key field.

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
            log.info("Checked against %s: %s", check.spec, check.summary)
            for document in check.results:
                kept = [p.message for p in document.problems if not p.holds_back]
                if kept:
                    log.warning("Noted in %s: %s", document.file_name, kept)
            for held_back in check.held_back:
                log.warning("Held back %s: %s", held_back.file_name, [p.message for p in held_back.problems])
            if check.passed:
                result.append({"documents": check.passed})
        return result

``check()`` logs nothing. It returns a
:class:`~airflow.providers.common.ai.document_spec.SpecCheck`:

* ``passed``: the documents to embed, with the spec's metadata added: ``spec_domain``,
  ``spec_document_type``, ``spec_version``, and ``document_id`` and ``language`` where the spec
  has them,
  and any field it defaults. They carry the text, so at scale embed them in the same task, or
  write them to object storage, rather than return them through XCom.
* ``results``: one per document, with its ``document_id``, ``file_name``, ``language``,
  whether it ``passed``, the length of each section found, the ``related`` documents it names, and
  its ``problems``.
* ``summary``: documents checked, passed and held back, and problems by kind.

Each problem keeps its parts, so a later task can count, report or alert on them without
reading the message: its ``kind`` (``count``, ``value_datatype``, ``value_not_allowed``,
``value_pattern``, ``value_range``, ``short_section``, ``language``, ``document_id`` or
``defaulted``), what it
is ``about``, a
``message`` such as "Item 8. Financial Statements and Supplementary Data has 207 characters,
fewer than 2000", what was ``found`` and ``expected``, and whether it ``holds_back`` the
document.

YAML or JSON, and checking specs in CI
--------------------------------------

A spec file ending in ``.json`` is read as JSON, and any other as YAML. A key repeated in a
mapping is refused, as is a key the format doesn't have, so a misspelled rule fails to load
instead of turning a check off silently. A YAML merge key (``<<: *defaults``) works, and a key
written beside it overrides the merged one. ``count: 1`` is read as ``"1"``.

``DocumentSpec.model_json_schema(by_alias=True)`` gives the format's JSON Schema, for editors
and for checking specs in CI. A JSON spec can name its schema in a top-level ``$schema`` key. A
test that loads each spec catches a broken one before a Dag does:

.. code-block:: python

    @pytest.mark.parametrize("path", sorted(Path("dags").glob("**/*.spec.yaml")))
    def test_spec_loads(path):
        DocumentSpec.load(path)

Not yet
-------

* Retrieval that follows related documents. For now they are listed in the results.
* Sections are found in text. When parsers report headings, a section will be matched against
  them first.
* Sections nested inside others, such as a chapter that contains articles.
* Checking a source ID against the store: a store that already holds it under another
  ``document_id`` points to a document loaded under two specs, or one whose key changed.
