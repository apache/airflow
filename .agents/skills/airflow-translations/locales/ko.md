<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Korean (ko)

This document provides locale-specific instructions for translating English Airflow UI strings into Korean. It inherits all global rules from the parent [SKILL.md](../SKILL.md).

## Translation Style

Use wording already established in existing `ko` locale files first. If a term has no established translation yet, prefer natural Korean UI phrasing over literal transliteration.

**English source:**

```json
"lastDagRun_one": "Last Dag Run",
"deleteConnection_other": "Delete {{count, number}} connections"
```

**Correct** — natural Korean UI wording:

```json
"lastDagRun_one": "마지막 Dag 실행",
"deleteConnection_other": "커넥션 {{count, number}}개 삭제"
```

**Incorrect** — overly literal or awkward:

```json
"lastDagRun_one": "마지막 Dag 런",
"deleteConnection_other": "{{count, number}} 연결들을 삭제"
```

## Context and Function

A translation should convey what the string does in the UI, not only what the English words mean. Before translating, find where the key is used under `airflow-core/src/airflow/ui/src/`, and check whether it is a button, a label or a message, what is shown around it, and what its placeholders contain.

**English source:**

```json
"activeFilter": "Active filter"
```

**Correct** — a label, shown as `활성 필터: <task>`:

```json
"activeFilter": "활성 필터"
```

**Incorrect** — reads as a button that applies a filter:

```json
"activeFilter": "필터 적용하기"
```

## Plural Forms

Korean resolves every count to `_other`, including 1, so an `_other` string is also shown for a single item. Use the same wording for `_one` and `_other`.

Avoid excessive use of the plural suffix `들`. Do not add it in `_other` keys or menu labels, or where a count or words such as `다음`, `선택된` and `모든` already show the plural. Keep it only where the sentence would otherwise read as a single item.

**English source:**

```json
"taskCount_one": "{{count, number}} Task",
"taskCount_other": "{{count, number}} Tasks",
"firstConfirmMessage_other": "You are about to delete the following connections:",
"drainDescription": "… The Dag pauses again once all unfinished runs finish."
```

**Correct** — same wording for both, `들` only where it is needed:

```json
"taskCount_one": "{{count, number}}개 작업",
"taskCount_other": "{{count, number}}개 작업",
"firstConfirmMessage_other": "다음 커넥션을 삭제하려고 합니다:",
"drainDescription": "… 이 실행들이 모두 끝나면 Dag가 다시 일시 중지됩니다."
```

**Incorrect** — `들` is shown even when only one item is selected:

```json
"firstConfirmMessage_other": "다음 커넥션들을 삭제하려고 합니다:"
```

## Counters and Spacing

Use counters consistent with existing `ko` locale usage and keep spacing readable:

- Insert a single space between Korean and adjacent English technical terms where needed (`Dag 실행`, `커넥션 ID`).
- Do not insert a space between numbers/placeholders and counters such as `개` (for example, `{{count, number}}개`).

```json
"deleteConnection_other": "커넥션 {{count, number}}개 삭제",
"taskCount_one": "{{count, number}}개 작업",
"taskCount_other": "{{count, number}}개 작업",
"lastDagRun_one": "마지막 Dag 실행",
"connectionId": "커넥션 ID"
```

## Particles and Placeholders

Preserve all `{{variable}}` placeholders exactly. Attach Korean particles outside placeholders and reorder phrases only when needed for natural Korean word order.

**English source:**

```json
"confirmation": "Are you sure you want to delete {{resourceName}}? This action cannot be undone.",
"description": "{{count, number}} {{resourceName}} have been successfully deleted. Keys: {{keys}}"
```

**Correct** — placeholders preserved and particles outside:

```json
"confirmation": "{{resourceName}}을(를) 삭제하시겠습니까? 이 작업은 되돌릴 수 없습니다.",
"description": "{{count, number}}개 {{resourceName}}이(가) 성공적으로 삭제되었습니다. 키: {{keys}}"
```

**Incorrect** — variable names translated:

```json
"confirmation": "{{리소스이름}}을(를) 삭제하시겠습니까? 이 작업은 되돌릴 수 없습니다.",
"description": "{{개수}}개 {{리소스이름}}이(가) 성공적으로 삭제되었습니다. 키: {{키들}}"
```

### Particles after `Dag`

`Dag` stays in Latin letters, so the particle after it depends on how readers pronounce it. The Korean Airflow user group settled on "대그" ([vote](https://discourse.airflow-kr.org/t/dag-vs-9-23/629)), so use the vowel-final particles `가`, `는`, `를`, `와`, and `로`. Paired forms such as `을(를)` are only for placeholders, whose value is not known in advance.

**Correct**

```json
"description": "Dag가 곧 재구문 분석될 예정입니다.",
"selectDescription": "이 Dag를 특정 날짜 범위에 대해 실행합니다."
```

**Incorrect** (consonant-final reading or a paired form)

```json
"description": "Dag이(가) 곧 재구문 분석될 예정입니다.",
"selectDescription": "이 Dag을 특정 날짜 범위에 대해 실행합니다."
```

## Tone and UI Voice

- Use neutral, slightly formal tone.
- Keep labels and messages concise for UI.
- Use polite confirmations in destructive actions:
  `"{{resourceName}}을(를) 삭제하시겠습니까? 이 작업은 되돌릴 수 없습니다."`
- Avoid colloquial phrasing.

## Terminology and Casing

- Keep `Dag` casing exactly as `Dag` (never `DAG`).
- Reuse established Korean role terms from existing `ko` locale files (for example, `스케줄러`, `오퍼레이터`), except for the terms kept in English below.
- Prefer established `ko` glossary by key context (for example, `Dag 실행`, `커넥션`, `변수`), and keep stable technical tokens in English: `XCom`, `Triggerer`, `Provider`, `REST API`, `JSON`, `URL`, `ID`, `UTC`.

### Agreed Terms

The Korean translation team [agreed on these terms](https://discourse.airflow-kr.org/t/airflow-ui/710). They take precedence over different wording in existing `ko` locale files.

| English | Korean | Notes |
| --- | --- | --- |
| Clear (task, Dag run) | `초기화` | Resets the state so that it runs again; it does not delete the record |
| Clear (filter) | `필터 초기화` | Returns the filters to their initial state |
| Clear (stored data) | `삭제` | Removes the data, for example in `taskStateStore.clearAll` |
| Clear (search text) | `지우기` | Empties the search box |
| Duration (run, task, parsing) | `소요 시간` | How long it took; `기간` reads as a date range |
| Duration (ISO 8601 value) | `기간` | A length of time, for example `P1D` |
| Any (asset condition) | `하나 이상` | `모든` means All |
| Scheduled Dags | `스케줄된 Dag` | Dags scheduled on an asset, for example; distinct from the task state `예약됨` (scheduled) |

`Run After` is the earliest time a Dag run can start. It has no fixed translation; choose wording that fits the screen where it appears.

## Terminology Reference

The established Korean translations are defined in existing locale files. Before translating, **read the existing ko JSON files** to learn the established terminology:

```
airflow-core/src/airflow/ui/public/i18n/locales/ko/
```

Use the translations found in these files as the authoritative glossary for terms not covered under [Terminology and Casing](#terminology-and-casing). When translating a term, check how it has been translated elsewhere in the locale to maintain consistency. If a term has not been translated yet, refer to the English source in `en/` and apply the rules in this document. If an existing translation does not match the English source or its use in the UI, fix it instead of reusing it.
