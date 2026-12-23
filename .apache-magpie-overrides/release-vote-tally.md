<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# Override: release-vote-tally — Airflow providers waves

## What this overrides

Adapts the `release-vote-tally` skill to Airflow provider waves, which are voted on as a set
and can drop single providers during the vote. It also adds a check of the testing issue whenever
the release manager asks for the status of the wave. Everything else in the skill, including its
golden rules and hard rules, still applies.

## Identifying the wave

- A wave is identified by its preparation date (`YYYY-MM-DD`), not by `<version>-rcN`. Find the
  thread by the `vote_subject_template` in
  [`release-management-config.md`](release-management-config.md).
- Providers waves have no planning issue and no `vote-open`, `vote-passed` or `rc-rolled` labels.
  Skip the planning-issue checks and the label proposal. The "Status of testing Providers" issue
  is not a planning issue.

## Classifying votes

- A vote line that names providers, for example `+1 (non-binding) for amazon and google` or
  `-1 for edge3`, counts for those providers only. Record the providers with the vote. It is a
  scoped vote, not an `AMBIGUOUS` one.
- A plain `+1` counts for the whole set, even when the voter adds that they only tested their own
  changes.
- A single reply can hold several scoped votes, such as `+1` for some providers and `-1` for
  another. Record each one.
- The pass rule applies to the whole set. A scoped `-1` does not count against the set. It counts
  against its provider, and the release manager decides on the thread whether to exclude that
  provider.

## Checking the testing issue with the votes

When the release manager asks for the status of a wave, at any time from the start of the vote until
the result, check its "Status of testing Providers" issue together with the votes. Testers often
report in a comment without ticking their box.

1. Read the issue body and all its comments. Compare each comment with the boxes and with the
   reactions that the release manager has already left.
2. Sort the reports that have no reaction from the release manager yet:
   - **Confirmed:** the tester says that the change works in the RC. Propose a positive reaction
     and a tick for each PR the report covers. Pick the reaction at random for each report from
     `+1`, `heart`, `hooray` and `rocket`, so that testers do not all get the same one. Tick the box
     of an issue such a PR fixes too, when the issue has a box of its own.
   - **Problem or unclear:** the tester reports a failure, tested something else, or does not say
     which change they tested. Propose no reaction and no tick. Show the report to the release
     manager first, because it can lead to excluding a provider.

   Skip the release manager's own comments. Anyone's test counts, not only the author's.
3. A PR can have a box under several providers. Tick only those that the report covers.
4. Show the proposed reactions and ticks in one list, with a link to each report, and apply them
   after the release manager confirms (**confirm first**).
5. Add a reaction with
   `gh api --method POST repos/apache/airflow/issues/comments/<comment_id>/reactions -f content=<reaction>`.
6. Fetch the issue body again right before editing it, because testers tick boxes too. Change only
   `[ ]` to `[x]` on the confirmed lines, check that the diff has no other change, and save it with
   `gh issue edit <number> --repo apache/airflow --body-file <file>`. Never untick a box. Afterwards,
   check that the number of ticked boxes went up by the expected number.
7. In the status, give the binding and non-binding votes, when the vote ends, the ticked and open
   boxes, and any reported problem. Open boxes do not block the vote.

## Drafting the `[RESULT][VOTE]` email

Use the email template and listing rules in
[`dev/README_RELEASE_PROVIDERS.md` § Summarize the voting](../dev/README_RELEASE_PROVIDERS.md#summarize-the-voting-for-the-apache-airflow-release)
instead of the skill's default body. In short:

- List binding `+1` voters by name only, without `(binding)` after each name.
- List non-binding `+1` voters for specific providers separately from the main non-binding
  list, with the providers in brackets after each name.
- For every excluded provider, give its binding and non-binding `-1` counts with the voters'
  names, and leave out a part whose count is zero.
- Keep the exclusion reason and the plan for the next RC, and let the release manager choose
  between the next wave and an ad-hoc release.
- Link the vote thread as `https://lists.apache.org/thread/<id of the [VOTE] email>`.
