# Recorded-time custody

This is an inventory and a reproducer, **not a protocol judge**. Quorum's
readers, the accepted evidence and the literal Rust tests supply the answers.
Use the shell entry from this repository. Never use a workspace target as input.
A nonzero exit, missing seal, missing result, `blocked`, `seat-only` or
`review-only` is **not** a candidate reproduction. Even `reproduced` is not
acceptance: the primary still judges the findings, independence and scope.

## No-crash comparison boundary

The Rust port is exercised by tool tests only in this slice. The running
driver still calls its original helpers. The comparison takes a sealed
schema-1 reference, a schema-2 capture and an independently established
build identity. It is not a general tape validator.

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

## Invocation

The primary pins the SHA-256 of `driver.sha256` separately from the
candidate commit. It lists **all** driver files, including this document
and the launcher, in C-locale relative-path order (lowercase SHA-256, two
spaces, path, LF). First authenticate the external manifest against that
pin and verify the launcher's bytes against its entry from a trusted shell
**before invoking it**. Do not rely on a substituted launcher to check
itself. In every mode the launcher recomputes the complete driver pin in
the fresh checkout before building. Outside review it also requires that
the full path delta from the base is precisely that set. The runner checks
the hashes again. Never substitute a pin computed from a proposed subject.

Pinned host: aarch64-apple-darwin, Rust 1.95.0 and corresponding Cargo,
Clippy and rustfmt via rustup; cached locked dependencies; Git, system tar
(including zip), Python 3 for the two unchanged hash-pinned compatibility
helpers. No network fetches. Use a trusted host and local read-only sources.
Give a full commit, the stacks directory and a nonexistent output directory
outside the checkout and evidence. Scratch is fresh under /private/tmp,
reported on stderr and retained on failure. Budget several GB. A launcher or
build failure before runner startup leaves no valid seal. Review runs accept
**only** the base below and overlay the driver, not protocol or test edits.

```sh
scripts/check-recorded-time-and-progress.sh --review --driver-sha256 "$DRIVER" \
  --candidate 091dc3e757bd0187f6f6875c06b90d566cf60f52 \
  --inputs "$STACKS" --out "$NEW_OUTPUT"
```

After review, commit and separate pinning of a candidate containing this
driver and no unrelated changes since that base, use the committed path.
For Recorded Time and Progress, reproduce the original obligations,
including how the readers treat retained challenge tapes, **without a
new external experiment**:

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
  `helpers.sha256` covers both existing Python scripts, including the import.
  They see only the pinned historical oracle and the detached run's fresh
  products in their original contract. Record resolved paths, versions
  and hashes of Git, tar and Python. No case discovery from build output.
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
