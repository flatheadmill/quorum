# Recorded-time custody

This is an inventory and a reproducer, **not a protocol judge**. Quorum's
readers, the accepted evidence and the literal Rust tests supply the answers.
Use the shell entry from this repository. Never use a workspace target as input.
A nonzero exit, missing seal, missing result, `blocked` or `seat-only`
is **not** a candidate reproduction. Even `reproduced` is not acceptance: the primary still judges the findings, independence and scope.

## No-crash comparison boundary

The Rust comparison takes a sealed schema-1 reference, a schema-2
capture and an independently established build identity. It is not a general tape validator.

Compare headers by field, not key order. After checking and removing only
the authorized additions, write the capture body as compact JSONL in the
input's object order, including nested payloads. Compare those bytes with
the **untouched** reference body. Spaces and equivalent string escapes on
the capture side may differ. Hash each complete input as received.

Both inputs must be UTF-8 JSONL without a byte-order mark, within the
locked reader's nesting limit. Each row ends with LF or CRLF; a bare CR
does not join lines. Reject duplicate keys at every depth, even in removed
fields. Integer `-0` denotes zero. `0.0`, `-0.0`, `0e0` and `false` are
not integer identities. Respect the native ranges: node IDs are i32;
input and desire IDs, ticks and ballot rounds are u64. An integer token
outside i64/u64 must not silently round to a float. Non-JSON numbers such
as NaN are not supported. These limits take precedence over permissive
parsing by the historical helper.

## Replacement baseline

From the project root, with locked dependencies cached:

```sh
bash scripts/check-replacement-without-borrowed-memory.sh "$SEALED_COMPATIBILITY_ORACLE"
```

One argument only. The external experiment belonged to `c24efe4`.
The baseline uses the working checkout, not a detached custody subject.
It verifies the entire oracle before replacing `target/replacement-evidence/`
and clearing the faulty-answer tape in `target/duel-evidence/` and the 161
named test tapes and JSON sidecars in `target/paxos-account-evidence/`.
Only a successful run seals the results and validation transcript. Never
interpret `baseline: complete` as external acceptance or full reproduction.

`c24.jsonl` is the accepted manifest's ordered `.tapes[]` (one compact
sorted-key object plus LF per line; original manifest SHA-256 in
`replacement::C24`). Custody compares all 124 records and the ordered
48 names to the sealed c24 inventory. The baseline needs only this embedded
extract and the oracle. No registry query or scan of target selects cases.
Capture those 48 names twice. The other 76 roles are 39 Raft and 29 Paxos
sweep roles and eight controls produced by the fresh tests. Require the exact four test-directory tape sets and judgments against
c24, accounting for the checked source-hash field in Raft cuts. Verify
all 124 c24 digests by hashing the checked header with only the producer
tuple set to c24, then the fresh, untouched body. No restamped tape is
written. Keep inspect, prefixes, replay (five expected divergences),
vote and account streams, checking them against the linked Rust readers.

Both paths use the same no-crash projection and legacy report checks.
Verify 1,049 sealed members; examine the 218 account and seven Duel inputs
with the linked account. Require the identified debug CLI's stdout to match
both the linked rendering and the sealed bytes in each form. Record the
unchanged four judgment hashes, not new judgments. Identical reports
alone do not identify the executable.

### Current test outputs

Both runners also check the fresh counterexamples written by the Rust
tests. Custody starts in an empty target. Use the oracle's 161
`counterexample/` labels to require the exact top-level tape set, **not**
to assign old answers to new inputs. Some writers now emit schema 2.
Check each test report and both CLI forms against the linked reader.
Independently join citations to raw rows in the valid prefix, check
admission and evidence boundaries, and retain the continued campaign's
ordered choices and claims. Check the faulty Duel control's covered empty
start and complete report on its own fresh bytes. Its five violations
remain assertions in `tests/duel.rs`.

These are regressions, not additions to the 450 frozen reports or the
custody inventory. The old Slice 2, Calm, account and Duel scripts and
their directory layouts are historical. See `a181ae7` for the scripts.

## Custody admission

Use the pinned aarch64-apple-darwin host, rustup Rust 1.95.0 and matching
Cargo, Clippy and rustfmt, cached locked dependencies, Git and system tar
(including zip). Use trusted local, read-only inputs. No network fetches.
Give a clean checkout at the full candidate revision, stacks and a fresh
output path outside both. Budget several GB under /private/tmp for the
fresh detached build. A launcher or build failure is not a valid run.

Review the exact change from `27c4c31`, not a class of allowed paths.
The old `--review` overlay is historical; use that revision to inspect
it. For a draft, review a clean private commit instead. Do not change
the product (source digest `d2cfecd5…`), dependencies or feature graph.
After review, the primary prepares two files **outside** the tree from
a trusted checkout. The first is Git's raw delta, including object IDs,
modes and deletions (a rename is delete + add). The second binds that
delta and every file's bytes, including unchanged driver data. No local Cargo configuration. Paths must
be regular, portable names; use the index's byte order. In a trusted shell:

```sh
set -eu
export LC_ALL=C
base=27c4c31e06ec5ffe49324c9bb6ae44c00a25bf07
git diff-tree -r --no-commit-id --no-abbrev --no-renames --raw "$base" HEAD > "$REVIEW/reviewed.delta"
delta=$(shasum -a 256 "$REVIEW/reviewed.delta")
git ls-files > "$REVIEW/paths"
{
  printf '# %s %s\n' "$base" "${delta%% *}"
  while IFS= read -r path; do shasum -a 256 -- "$path"; done < "$REVIEW/paths"
} > "$REVIEW/driver.sha256"
shasum -a 256 "$REVIEW/driver.sha256"
```

Distribute the full commit and the last SHA-256 separately. **Before**
running any candidate code, independently authenticate the manifest
and launcher in the clean checkout using the received pins, not pins
derived from the subject under test:

```sh
set -eu
test "$(git rev-parse HEAD)" = "$CANDIDATE"
test -z "$(git status --porcelain --untracked-files=all)"
printf '%s  %s\n' "$DRIVER" "$REVIEW/driver.sha256" | shasum -a 256 -c -
launcher=scripts/check-recorded-time-and-progress.sh
test ! -L "$launcher"
grep -Fx "$(shasum -a 256 "$launcher")" "$REVIEW/driver.sha256"
shasum -a 256 --quiet -c "$REVIEW/driver.sha256"
```

The authenticated launcher regenerates the delta and manifest in the
detached checkout and checks the pin **before building**. The Rust runner
rechecks them and the subject before and after custody. The full run
without a new external experiment is:

```sh
scripts/check-recorded-time-and-progress.sh --candidate "$CANDIDATE" --driver-sha256 "$DRIVER" \
  --inputs "$STACKS" --no-probes --out "$NEW_OUTPUT"
```

This checks the clean candidate and its exact delta from the base. It is
not an overlay review. On success `result.json` says `state: reproduced`,
`probes: none` and `acceptance: not assessed`. The driver checks the
retained inputs at the layers described below. It rebuilds the four
single-edit bridge controls but does not repeat whole challenge campaigns
or establish their independence. The closing evidence bundle documents
the original challenges separately. No fresh-context challenge is implied.

Separately, to reproduce **both** independent experiments if commissioned,
omit `--no-probes` and supply the complete sealed pair (`probes: bench+audit`).
There is no implicit no-probe default or fallback. Mixed or partial
arguments fail. The optional path is not exercised by the closing run:

```sh
scripts/check-recorded-time-and-progress.sh --candidate "$CANDIDATE" --driver-sha256 "$DRIVER" \
  --inputs "$STACKS" --probes "$PROBES" --out "$NEW_OUTPUT" \
  --bench-plan "$BP" --bench-receipt "$BR" \
  --audit-plan "$AP" --audit-receipt "$AR"
```

All four digests are SHA-256 of the respective **SHA256SUMS bytes**,
delivered out of band. Never infer these pins by inspecting the directory
being checked. `$PROBES/{bench,audit}/{plan,receipt}` are separate closed
trees. Do not give either participant the other's material or the custody
map. See [the seat contract](SEAT.md) for the two invocations per seat:
one independent execution and a separate gate reproduction.

## Boundaries and pointers

- `sources.sha256` selects historical manifests and exhibits under stacks.
  `bundles.tsv` binds aliases to roots. Verify every named file and close
  each consumed root, including the preserved L bundle of 421 original
  inputs and the c24 evidence archive. Only that exact archive has
  a hardlink exception: 575 links within external-probes to previously
  listed regular members. Verify all member hashes including these.
  Never run an archived executable.
  Record resolved paths, versions and hashes of Git and tar. No case
  discovery from build output.
- `claims.tsv`: scope, family, count, archive, expected verdict histogram.
  Require exact B literals, separate supplements, controls and inline
  cases. Compare the closed 1,663 names with both library and CLI. The
  1,582 R/P histories are not 1,582 matrix successes. `P.queue` is
  non-credit; the overlapping first orphan is checked twice and counted
  once. Immediate hit/miss requires an established fault-free diagnostic.
- `inventory.json` is sealed into the result along with `registry.json`,
  `subject.json` (including all checkout file hashes), build/test logs,
  `groups.json`, `results.jsonl` (one key and layer per obligation) and
  `not-run-or-blocked.json`. Reread the index before success. Raw native
  exhibits are under `history/ID/ALIAS/`; other key paths point to their
  respective directories, controls via `artifacts`. Complete progress and
  account reports there retain setup, bounds, causes, lines and versions;
  no reclassification by top-line count. The final SHA256SUMS hashes the
  reports, raw bytes, any aggregate results and the reproduced receipts.
- Native: compare the whole body byte for byte against the designated
  archived producer, check all other header fields and both complete
  implementation tuples, recapture in the same build and cross-check the
  CLI. Compare whole JSON reports with only independently checked input
  hashes and replayer tuples factored out. Prefixes mean incremental
  projection from empty through every complete row, not replay of every
  truncation. Strict replay only on the corresponding build. Reset histories
  and four single-change bridge controls each use isolated checkouts.
  The archived bridge file predates crate-visible `lift`. Verify its edited
  file hash with this visibility difference accounted for, and separately
  hash the actual single-edit candidate file. Never build the historical
  source in its place. No
  historical producer is restamped or run as the new subject.
- c24's 124 slots include overlapping tapes. Where historical expectations
  come from the archive, fresh test evidence supplies **only** actuals.
  For the eight wrong-control slots also compare both fresh
  `expect.json` files to the archived report, including wrong-factory
  judgments and divergence evidence written by the tests.
  Oracle keys count 225 inputs, two reports per key. The four accepted
  judgments and six causal comparisons are additional checks, not new inputs.
  438 specific Rust tests come from the accepted clean test transcript,
  not a new test count. Their names include the literal and isolated
  discriminators referenced by the accepted map.
- `controls.tsv`: source/extraction alias, relative file, original SHA-256,
  **layer**, expected verdict, account line or discriminator, native-body
  relation (`-` = not applicable). Roles, not unique bytes. 465 rows:
  revised full reports, ordinary readers on hostile tapes, five exact Raft
  trace reasons, membership boundaries, isolated-control reports, projection
  only and explicit non-credit. `paired-projection` reads both foreign
  bridge tapes, **not** strict comparison. Check the control tape roots
  bidirectionally. In the 36 off-script Heal histories, read both account
  and progress: require the altered opening refusal (9), refusal before
  opening (4) or failed setup (23), never credit. These are new negative
  guards for altered schedules, **not** historical reader dispositions.
  `unsupported` requires the exact undeclared configuration refusal from
  both readers, not detection of a protocol error. Unchanged hostile
  controls must match the native bodies, not count as kills.
  Separate `ordinary-account` failures from clean-account `reader` misses,
  pre-opening refusals, unchanged credits and diagnostics. Cross-check
  retained disposition fields against standalone regrades, not pre-fix
  or paired grades. The result names the source log. For hostile Return
  also check `t/variants-declared.jsonl` (delta and fault presence); for
  Immediate retain the reviewed change from outcome_miss to
  not_established on account failure. `present` means history establishes
  a fault but not its exact line. Preserve the fresh line, never promote
  it to a historical expectation. Archive labels such as `paired`
  do not turn a fresh ordinary read into a paired experiment. Preserve
  old paired grades, censuses and producer strict judgments on their own
  manifests. Current isolated evidence is the named tests, not a rerun
  of every historical switch or a claim to reproduce an entire census.

See the pinned map's `claims.md`, `controls.md` and `producers.tsv` for
the original roles, non-credit distinctions and layer-specific tests.
No refresh mode. Investigate discrepancies with the original and fresh
bytes; a changed input set needs its own review.
