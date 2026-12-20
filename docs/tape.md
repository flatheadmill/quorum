# Complete simulator tape — replacement and recorded time

The simulator writes and flushes each complete JSONL row before projecting its
world effect into memory. The file is authoritative; retained rows, per-node
records, chosen maps, and network queues are execution indexes. A successful
flush is this simulator's commitment boundary. It is **not** an `fsync`, a
physical WAL, or a promise to recover a torn write.

The deterministic simulator assumes its host remains stable for the duration
of a run. It owes logical write ordering and complete flushed rows, not survival
across power loss, kernel failure, or storage-device failure. `fsync`, journal
recovery, and torn-write repair belong to a future production storage adapter;
they are deliberately not requirements of the pedagogical bench.

A turn has this order:

```text
dispatch -> desire* -> close(count) -> (attempt -> result)*
```

The dispatch contains the complete `Input` before `receive` starts. Context
collects only a private vector. The entire answer, including an empty answer,
closes before any effect is attempted. A refused third effect leaves the fourth
desire visible and unreached. An inhabitant panic leaves an open invocation;
that simulator cannot dispatch another input after a caught panic.

The serializer only flattens **world-owned** fields. Algorithm messages, saved
records, and commit values stay intact under `message`, `record`, and `entry`.
No algorithm key is reserved or renamed. Saved null is a value; a missing
`record` is invalid. Duplicate JSON object keys are rejected at every depth.

## Build and run

```sh
cargo test --locked
cargo run --locked -- capture raft target/raft.jsonl
cargo run --locked -- inspect target/raft.jsonl
cargo run --locked -- prefixes target/raft.jsonl
cargo run --locked -- replay target/raft.jsonl
cargo run --locked -- vote target/raft.jsonl
```

`quorum scenarios` lists native capture names, including the replacement cuts,
paired histories, re-learning stories and bounded sweep baselines. Each name
also streams directly to stdout. `capture` writes its tape path and prints
the final projection summary on stdout.
`inspect`, `prefixes`, `replay`, `vote`, and `paxos-account` consume the file
without modifying it. Usage and file I/O errors fail on stderr. The independent
account instead returns protocol findings and world-reader errors inside its
report, with exit status zero. Reports hash original bytes and cite one-based
JSONL lines; the row sequence itself is zero-based.
The CLI's `capture` output path is explicitly overwritten if it exists.

The current reproducible evidence command takes the independently sealed
compatibility oracle, not a freshly generated answer key:

```sh
bash scripts/check-replacement-without-borrowed-memory.sh "$SEALED_COMPATIBILITY_ORACLE"
```

Give exactly one argument. The command replaces `target/replacement-evidence/`
and clears the generated faulty-answer tape in `target/duel-evidence/` before
running the tests. It captures the 48 accepted names twice, checks all 124
roles (five expected replay divergences), compares six projections and
regenerates 450 complete historical reports. It retains the validation
transcript, manifests and seal. See the [custody tool](../tools/recorded-time-custody/README.md)
for the inventory and the separate full reproduction command.

This is a baseline, **not** full custody or external acceptance. The second
argument belonged to the external experiment at `c24efe4` and is refused.
Earlier `check-slice2`, `check-calm`, `check-paxos-account` and `check-duel`
scripts describe their historical revisions, not this command.

## Schema 3: recorded wake custody

The first recorded-time inhabitant is a literal host fixture, not a new Raft
or Multi-Paxos policy. The existing 48 scenarios still capture schema 2.

```sh
cargo build --locked
target/debug/quorum capture wake-custody target/wake-custody.jsonl
target/debug/quorum prefixes target/wake-custody.jsonl
target/debug/quorum replay target/wake-custody.jsonl
target/debug/quorum capture wake-cuts target/wake-cuts.jsonl
target/debug/quorum prefixes target/wake-cuts.jsonl
target/debug/quorum replay target/wake-cuts.jsonl
cargo test --locked --test recorded_time --test schema_two
```

The world clock still advances by one synthetic tick. Both legacy
`tick_interval` and `deadlock_threshold` must be zero. A global Tick dispatch
or automatic no-progress judgment is invalid in this grammar. An idle run
ends at its declared horizon; this says nothing about protocol progress.

Use `Simulator::timed` with a `time::Node` factory. Construction is effect-free.
Successful spawn or recovery records the local clock offset and owes an
immediate Start. A prefix here is `awaiting_start`; only an arm targeting
this Start can intervene. Use `spawn_with` or `recover_with` to set the offset
and optional completed-result cut. Failed reconstruction records a null
offset, consumes no incarnation and owes no Start. The incarnation and offset
are host metadata, not arguments to the inhabitant.

Each dispatch records `observed_at` in the recipient's local coordinate
(synthetic tick plus the current life's offset, checked for overflow).
`time::Input` exposes only input identity, recipient, observation and one
event: Start, Wake, Client payload or Message with sender and payload.
Message admission, ancestry and scheduling coordinates stay on the tape.
In particular, a queued arrival is observed at dispatch, not at its earliest
possible delivery time. Compare local observations only within a life.

The old Context collects protocol desires as before. A returned
`Some(Schedule { deadline })` is one final desire in the same answer.
Its desire, attempt and result carry the local deadline: an integer to arm
or replace, null to clear. Returning no Schedule preserves the registration.
Only a fulfilled result changes it. A deadline at or behind the creating
observation gives a refused `non_future_deadline` result and stops execution;
no clamping. Counts, abandonment and cut boundaries include this last desire.
No private timer name appears in the grammar.

Pause and resume name a live incarnation between steps. Pause withholds both
messages and wakes; messages stay unarrived in network custody. A paused
client submission fails before allocating an input id. On the next advance
after resume, the frozen ready messages drain in admission order before the
world selects the still-due registrations in NodeId order. A superseding
contact can thus prevent a Wake; a quiet late process gets one Wake at its
actual local observation. Dispatch consumes the registration. Crash retires
both pause and registration, **not** previously admitted envelopes.
An envelope held past its delivery tick remains pending. Resume is not a
dispatch: even an overdue registration owes no Wake between resume and
the next advance. A client refused before admission leaves no tape row.

The terminal account adds `time`: live clocks (life, offset, registration and
pause), the owed Start, and the wakes eligible at the post-message selection
boundary. A prefix awaiting an armed crash reports `awaiting_crash`.
An arm names one global input id, not the next input for the named node.
Another process can consume that id while the target is paused. Schema 3
`inspect` then shows `overtaken_arm` beside the account. A missed arm still
occupies the only slot (including for Start cuts); it neither fires later
nor clears itself. Check the actual crash row for every required cut.
The `finalized` tail alone does not certify a horizon or a successful cut:
read the final row's reason and remaining account.

Projection checks chronology and ancestry without executing the inhabitant.
Strict replay reexecutes the recorded dispatches and checks protocol desires
and scheduling publication before effects. It does not redraw delays or
run the live scheduler. A cut can abandon a desire without any attempt or
result to corroborate its contents. The legacy bridge must strictly
replay **both** tapes as well as pair the abandoned ids and cut boundaries.
Legacy protocol witnesses do not interpret this input contract.

In `wake-custody`, node 0 starts at local 1000. Its first arm is replaced,
cleared and replaced by two private duties. A quiet pause produces one
Wake at 1008, servicing both. Noise then contact at tick 12 supersede a due
registration without firing it. A later pause and crash leave a queued
message for the replacement, which starts at local 22 and wakes at 26.

In `wake-cuts`, a directed partition expires during a pause. At tick 6 the
first released message triggers a cut before its Schedule; the second
drops. A second paused life crashes with a message still held. At tick 10
that message drops and a replacement completes both Start results before
a cut: the Save survives, the registration does not. Both nodes wake at
tick 14. At tick 16 the peer fails reconstruction and the owner's deliberately
non-future deadline is refused. The prior registration remains at 18.
The prefix after that result is `refused`; the final row records why.

The fixture ignores input ids. Its relabeling test checks the translation
plumbing, **not** equality-only use of a protocol token. A token test must
rename input ids and typed incoming token fields together, invert the map
on emitted tokens without rewriting user data, and distinguish equality
from an ordering comparison on a stale grant after the next round opens.

## Legacy policy bridge

Run the same controller twice, once on schema 2 and once through the
schema-3 adapter. Use a fresh output directory per pair:

```sh
cargo build --locked --offline
target/debug/quorum bridge-capture calm target/bridge-calm
target/debug/quorum bridge target/bridge-calm/old.jsonl target/bridge-calm/timed.jsonl
target/debug/quorum bridge-capture raft-cut-sweep target/bridge-branch 1 0
cargo test --locked --offline --test bridge --test schema_two
```

Both commands print the same comparison report. Capture creates a new
directory only after both runs pass; comparison reads two existing files.
The 48 schema-2 scenario names retain their ordinary capture behavior.
The bridge supplements run the policy in the build:

- `bridge-alignment` recovers at 4 and 9 with period three. The jittered
  `bridge-raft-2`, `bridge-raft-5`, `bridge-paxos-2` and `bridge-paxos-5`
  cut a Tick after two results and recover one step later.
- `bridge-raft-zero` never wakes, even after reconstruction.
  `bridge-leader-client` cuts after the leader saves a client entry but
  before it sends the entry to its peer.
- `bridge-refusal-1` and `bridge-refusal-3` deliberately configure disjoint
  single-acceptor memberships. These are world refusal controls, not valid
  consensus configurations. A second, conflicting claim ends a message
  turn. Frozen Ticks not yet reached correspond to registrations due now.
  None of the three policies issues Commit on Tick; a refused Tick is
  outside the comparison.
- `recover-62-timeout-50`, `recover-61-timeout-50` and
  `recover-62-timeout-51` are the three historical Raft schedules.

The adapter wraps the original node and configuration. Its Start sets
the next strictly later multiple of the historical interval without
running the protocol. Only Wake invokes the old Tick and appends a
Schedule. An interval of zero produces neither. Only zero offsets are
valid for this comparison; it does not assume production clocks align.
The old deadlock threshold is preserved as metadata, not executed on
schema 3. A pause, a legacy deadlock, an unfinished run or an unfired
arm cannot establish correspondence. The three historical inhabitants
use sender and payload, not network times or ancestry. In their old
envelope type the missing fields are set to `u64::MAX`, never borrowed
from the world. This is not an adapter for arbitrary third-party code.

Both tapes must pass strict replay on the current implementation before
comparison. A historical binary must replay its own evidence separately;
link it to a new schema-2 capture by checking both build identities, every
other header field and every subsequent byte. Diagnostic replay alone
does not satisfy this requirement.

In the report, `inputs[i]` and `desires[i]` give the new ids for old id
`i`; `lines[i]` gives the one-based new line for old line `i+1`. The only
gaps are validated Start turns and Schedule publications, listed by id.
Message ids do not shift. Every other row pairs in order, including delay,
arrival, drop, parent ids, local result, classification, failed recovery
and final work. Neither side can have an unmatched protocol row. Never
translate numbers inside a payload, record or chosen value.

Map the target of **every** cut. A fresh Start between arming and dispatch
can take an id that the old host would give to the intended input. Use
relative positions only when the prefix guarantees the same intervening
allocations; otherwise rehearse each host. Running identical commands
does not by itself make a pair.

For either cut sweep the optional arguments name an **old uncut baseline**
input and a completed-result count. Rehearse both baselines to locate the
new input, keeping the count fixed. `cuts` pairs the actual crash arms
from the crash rows. Even a full old Tick cut ends the new life **before**
the Schedule. The abandoned suffix then contains just that Schedule; a
cut after its result has no old counterpart, even when both successors
learn the same thing. The tests cover every old sweep boundary and the first
election and reservation cuts. This checks host custody, not progress
under a new protocol timing policy.

## Schema 3: diagnostic progress judgments

```sh
cargo run --locked -- capture judge-omit-send target/omitted.jsonl
cargo run --locked -- replay target/omitted.jsonl
cargo run --locked -- progress target/omitted.jsonl
```

Strict replay checks custody; `progress` independently reads a projected
tape. A successful command prints a report, **not** a passing verdict.
Require both checks. This section covers the `judge-*` cases. These
exercise the judge with historical Raft on the legacy adapter. Filters
change actual outputs before the host sees them, never a recorded row.
No `judge-*` result certifies a new timing policy or the native progress matrix.
Schema 2 retains its distinct-slot no-progress observation, not a timeout
on knowledge, a quiet network or a leader's inactivity.

The declaration fixes the ordered bench controls, membership, live set,
deadlines and any work before capture. A schema-3 bench `interval/open`
row contains its SHA-256. It is optional for other tapes and allowed only
once, between fully drained turns. The marker separates setup from later
activity even within one tick. The reader checks the scenario configuration,
marker and actual controls, including the order of equal-valued Clients.
It does not locate the opening by searching for an eventual winner.
Missing observations are not proof. Wrong configuration or digest is an
error; a script that missed its controls cannot earn satisfaction.

Read `quorum-progress/2` with one-based lines into the named source digest:

- **Premises.** The host pass does not classify payloads. Check the live
  majority, life continuity, declared pause, effective directed partitions
  (including silent links), outside interference and service of published
  deadlines. Projection already enforces Start, immediate dispatch and
  serial drain. Before the marker, pending traffic into the set is due
  once by s+D. Later live-set Send results through the horizon require
  dispatch in 1..3, not just arrival. Unissued effects impose no delivery
  obligation. Check holds introduced through the horizon inclusive. A
  hold must still be effective at the next advance, even if that advance
  is in the tail. A one-tick hold between steps cannot withhold anything.
  A hold introduced only in the tail can still cause a late delivery,
  but does not itself break the earlier link premise. Outside Send admission
  into the set breaks silence even if held past the tail. Check the
  observation tail through horizon+3, closed by a
  later advance or a clean horizon finalization. No outcome earns tail credit.
- **Acquisition.** Distinct durable votes, including the candidate's,
  must trace through a request and a grant to the quorum-completing
  dispatch in that life. A matching vote may predate the request turn;
  a reply without a witnessed request parent gets no credit. The old
  dialect starts candidacy on Wake. These rules do not parse PreVote.
  Require the first serving Sends on that input,
  no loss or supersession and per-target coverage through the horizon.
  In these diagnostics the gap limit is five: a last Send at 12 covers
  through 16, not 17. Drain cases explicitly require maintenance of an
  authority already acquired before the opening.
- **Knowledge.** Follow the declared external ordinal from its input
  through the durable slot, term and typed value and actual replication.
  Require fulfilled Commit results in the specified lives by the literal
  bound. Keep late knowledge and knowledge despite a failed premise visible.
  Mark earlier learning per target. If all targets already knew the work,
  `setup.work` says `setup_not_reached` and knowledge is `already_known`,
  not a satisfied progress claim. Acquisition is judged separately.
- **Open work.** At the horizon list unknown targets for that occurrence
  and outstanding current-authority attempts carrying its placement.
  Do not count unrelated heartbeats, old epochs or equal values in
  other slots. A pre-opening Send can still be current. A missed deadline
  may leave no work open.

The observations and conditional conclusions are separate. An established
host with a missing outcome yields `violated`. A failed premise yields
`no_conclusion`; an insufficient prefix yields `not_established`. A live
member's refused effect inside the outcome window is a cited
`stopped_by_inhabitant`, not a mere unfinished turn. A protocol reading
error cites its first row and retains the host pass and readable prefix
without certifying the outcome. A script mismatch can prevent credit,
not excuse a witnessed omission under established host premises.
Compare `judge-idle`, `judge-no-arm`, `judge-no-rearm`, `judge-no-first`,
`judge-omit-send` and `judge-late-link`. Only the last has an actual
delivery failure. `judge-no-vote` still dispatches positive replies,
but they have no matching durable vote. `judge-duplicate` distinguishes
two occurrences of x, and `judge-current` separates delivery in the tail
from work still open at the horizon. Compare `judge-work` with
`judge-no-commit` under identical bench controls, and `judge-healed`
where all learning predates the marker. `judge-short-holds`,
`judge-held-link` and `judge-outside-held` distinguish effective link
failure from a fleeting hold and a non-silent outsider.

## Schema 3: native timed Raft

```sh
cargo build --locked --offline
target/debug/quorum capture R.high-term.0000 target/high-term.jsonl
target/debug/quorum replay target/high-term.jsonl
target/debug/quorum progress target/high-term.jsonl
cargo test --locked --offline --lib raft_time::
cargo test --locked --offline --lib progress::native::
```

The 1,137 `R.*.NNNN` cases are the Raft rows of revision B, verbatim
in `src/raft_time/raft-b.jsonl`. The interval digest covers one compact
row without its newline. Each `raft-time/1` node declares the case,
ordered members and one profile. The factory checks the case/profile
combination; the reader checks the complete header and ordered controls.
Negative profiles cannot be combined. There is no Tick in this protocol.

A Wake's opaque input id identifies one PreVote transmission, not an
election term. The round echoes candidate, token, prospective term and
last position. A valid response's higher **actual** term still matters
after a restart even though its expired grant does not. Real candidacy
requires the fulfilled term and self vote. A serving epoch starts with
the dispatch completing a real vote quorum; the first Sends must come
from that answer. The leadership Save precedes those Sends. Native
`tagged_log_append` records, wire entries and Commit use `["noop"]` or
`["cmd", value]`. A historical `log_append` of raw `["noop"]` is invalid
here, not an implicit migration. A client submitting that same value
now gets `["cmd", ["noop"]]`.

Read `raft-time-progress/1` alongside strict replay. All citations are
one-based. Setup separately checks the opening, cut, durable prefix,
term relation and contact anchors. Premises use the same payload-blind
host pass as the diagnostic adapter. The three tail advances settle host
obligations only. Acquisition lists candidate epochs, grants, service
to each required peer and losses. The trace separately checks advisory
rounds, designated owner and correction budget. For inherited work, read
both the Command and the new leadership Noop under each knowledge target.
Only a Command placement creates client work.

- `R.stale`, `R.pair` and `R.high-term` require bounded acquisition and
  knowledge. The Noop-omission controls must acquire but leave x unknown.
- Only `R.idle` and `R.omit-heartbeat` measure continuity from the first
  eligible quorum. Reacquisition cannot repair a gap. Healthy idle also
  requires owner 0. Diagnostic reset, equal-period and own-deadline
  outcomes are observations, not additional native successes.
- The directed-link controls withhold liveness conclusions. Inspect
  actual learning and open work independently.
- `R.grants` and `R.entries` are separate lifecycle supplements, not
  matrix rows. Read `supplement` for the held grant's ancestry or the
  four typed placements and Commit lines across recovery. Their planned
  continuity failures remain visible.

## Multi-Paxos Calm

```sh
cargo run --locked -- capture calm target/calm.jsonl
cargo run --locked -- inspect target/calm.jsonl
cargo run --locked -- replay target/calm.jsonl
cargo run --locked -- prefixes target/calm.jsonl
```

Calm uses nodes 0, 1 and 2 as acceptors, learners and eligible proposers, with
only node 0 active. Node configuration records those role memberships,
`active_proposer`, `from_slot: 0`, `initial_round: 1`,
`initial_state: "empty"` and the required
`contract: "replacement-without-borrowed-memory/1"`. Quorum is derived from the acceptor set. The header
and node acceptor sets come from the same scenario membership. A null active
proposer disables campaigning in receiver fixtures; it does not make an
otherwise configured proposer ineligible to send owned protocol messages.

The seed is 42, latency is 1 with no jitter, ticks occur every step, and the
no-progress threshold is 200. Three tick-zero client commands queue alpha,
beta and gamma. The first Tick durably reserves `(1,0)` before starting one
fixed-suffix Prepare campaign, including self through the network. The first distinct Promise quorum
freezes adoption at tick 3 and issues the three Accept broadcasts without
another Prepare. Fulfilled acceptance quorums exist at tick 4; proposer
knowledge and claims follow at tick 5, and other learners claim at tick 6.
Tick 8 finalizes with reason `horizon` and an empty unfinished-work account.

`src/multi_paxos.rs` owns ballots, protocol parsing and transitions:
`start_campaign`/`prepare`/`promise` cover Phase 1,
`receive_promise` freezes the quorum, and `propose_waiting` interleaves
adopted slots with FIFO clients without consuming a client for an adoption.
All reports' slot/ballot values are retained until freeze so even a
lower-ballot contradiction cannot hide behind a higher report.
`accept` orders persistence before acknowledgment; `receive_accepted`
licenses Commit/Chosen from distinct matching replies. `learn` guards both
learning paths, including self-Chosen and the same value under a later ballot.
Commit carries the JSON value alone, including null. Claims may be sparse;
they are not in-order application. Nack never triggers retry or abandonment.

The sealed historical Calm evidence contains the following artifacts.
Current replacement evidence regenerates native captures under schema 2 and
compares their bodies with those immutable bytes using only the exact
commissioned projection:

- `calm.a.jsonl` and `calm.b.jsonl`: byte-identical complete captures.
- `calm.replay.json` and `calm.prefixes.json`: public validation reports.
- `calm.chosen-before-known.jsonl` and its inspection report: the original
  bytes through the second matching fulfilled acceptance for slot 0, before
  any Accepted dispatch or Commit desire. This cut is an interrupted drain,
  not a finalized scenario.
- `evidence-map.json`: one-based tape lines for campaign, freeze, choice cut,
  quorum/Commit/Chosen, self-Chosen suppression and finalization, plus source
  anchors and the implementation identity.
- `receiver-*.jsonl`, `.evidence.json`, `.replay.json`, and `.prefixes.json`:
  real-node/scripted-peer transition fixtures, including adoption/FIFO
  controls, stale/repeat precedence, Nack outcomes and required null fields.
- `source-manifest.sha256`, `tape-hashes.sha256`, and `validation.txt`.

Receiver peers are reconstructed from recorded test-local configuration by
`tests/multi_paxos.rs`; they deliberately have no public CLI factory. Each
fixture interprets every row prefix and strictly replays its closed portion.
Deliberate conflicting-value and malformed-input panics retain their open
invocation; their `.closed-prefix.jsonl` and replay report certify only the
preceding closed portion, not the panicking input.

The fixtures establish receiver behavior, not globally legal Paxos histories.
The choice cut is the declared workload's hand-worked protocol interpretation.
Neither those observations nor strict replay substitutes for the independent
`paxos-account` below. It can judge the retained bytes without regenerating them.

## Multi-Paxos Duel

```sh
cargo run --locked -- capture duel-inclusion target/duel-inclusion.jsonl
cargo run --locked -- capture duel-exclusion target/duel-exclusion.jsonl
cargo run --locked -- paxos-account target/duel-inclusion.jsonl --json
```

The replacement evidence command consumes the sealed accepted-base corpus.
The earlier Duel commission remains immutable historical provenance:
`duel-commission-e5a1518f.md`,
SHA-256 `e5a1518ff5f24b01dabe46520cf326256a75c0aeaafd6a38212a34e54f6d78fa`.
No retained input or answer key is refreshed.

Duel uses native inhabitants at nodes 0, 1 and 2, all acceptors and
learners, with eligible proposers 0 and 1. Node 0 campaigns at `(1,0)` and
node 1 at `(2,1)`; node 2 is inactive. Spawn order is 0, 1, 2, followed by
tick-zero clients x to node 0 and y to node 1. Both campaigns begin on their
first Tick, each after its fulfilled reservation Save. Latency is 1 through 4,
ticks occur every step, initial states are empty, and the no-progress threshold
is 200. No faults or retries are injected.

The line numbers below identify the sealed historical tapes, not the new
schema-2 captures. Current tests derive causal boundaries from their rows;
the compatibility comparison verifies the exact projected historical body.

| Scenario | Seed | Allocation / first admission | Observed choices |
| --- | --- | --- | --- |
| `duel-inclusion` | 331 | 172 / 173 | y at slot 1, line 229; x at slot 0, line 251 |
| `duel-exclusion` | 1271 | 186 / 187 | y at slot 0, line 242 |

Inclusion freezes B's reports at 106/165, including the lone old x acceptance
at Save 114. Its answer adopts x at slot 0 before spending the waiting y at
slot 1. Exclusion freezes two empty reports at 159/182, despite the lone old
x acceptance at Save 126; B may use y at slot 0. Its later self-report at
197 remains visible but cannot revise that decision. The selected schedules
are not a one-message counterfactual or a frequency claim.

At both allocation cuts, absence of choice is established by three covered
declared-empty acceptors, no interpretation findings, and the complete
fulfilled-acceptance inventory containing only that one old Save.
`no_conflicting_choices` alone is not a no-choice proof. Every obligation
present in each allocation/admission cut equals its full-run object except
the safety summary at the cut line. Attempt origins and first Promise-quorum
observations also match; replies, resolution and other tail-dependent fields
are not required to match across prefixes.

A's lower attempt has one Accepted and two Accept-joined Nacks. It has work in
flight at the cuts but ends unresolved with no exact certificate and no
current world work. Inclusion relates it to B's same-value choice; exclusion
relates it to a different value chosen for its slot. Neither relation makes
the lower attempt a client completion, permanent loss, or pending scheduler
work. Before finalizing at horizon 28, the scenario requires an empty world
account. The fixed workload's five-hop bound at maximum delay 4 explains that
finite horizon; it is not a liveness theorem.

`tests/duel.rs` also declares an evidence-only wrong-answer wrapper. It replaces
B's inclusion answer `[x@0,y@1]` with `[y@0]` and retains the prefix through
the first y certificate. FIFO/drain fail at allocation and adoption fails at
each Accept admission, while fresh count is one allowance spent once, gate
and authority remain established, and the ordinary certificate is not hidden.
There is no fabricated conflict or adopted ancestry. This wrapper is neither
a production scenario nor a strict-replay claim for the honest inhabitant.

The replacement command captures both honest runs twice and retains inspect,
strict replay, every-prefix and independent account reports. Exact body
compatibility removes only verified first-incarnation metadata, first-claim
classification and the complete first-Tick reservation triples; it adjusts
only affected close counts and sequence/desire references. Headers and build
identities are verified separately. No answer or payload normalization is
allowed.

All 218 frozen old-contract account cases and seven Duel cases are examined
again from their original bytes. Complete JSON and human reports remain
byte-identical, including the historical `multi-paxos-account/1` identity and
`d8886526` interpretation. The four accepted judgment hashes remain pinned.
New-contract reports declare `multi-paxos-account/2` and
`replacement-without-borrowed-memory/1`.

### External probe bundle

The optional directory contains `probes.json`, exact probe sources and
independent rerun receipts. The manifest's `implementation`
must equal the fixed candidate's captured build identity. Its `probes` array
contains exactly one `raft` and one `multi-paxos` entry. Each entry names:

- `protocol`, the pre-execution `prediction` and `causal_account`;
- `sources`, a relative-path-to-SHA-256 map, and the executable `argv`;
- `independent_receipt` and `independent_receipt_sha256`.

Each receipt binds the same implementation, source map and prediction,
`matches_prediction: true`, `returncode: 0`, and the independent run's
`stdout_sha256`. The command copies the exact sources and receipt, executes
the probe in its retained directory, and requires byte-identical stdout.
It supplies `QUORUM_REPO`, `QUORUM_BINARY` and `QUORUM_EVIDENCE_DIR`; Cargo's
cache remains an ordinary build dependency, not protocol input. Both outputs
and exit status are retained. Receipt reproduction is evidence, not acceptance;
reviewers still judge the result.

## Schema 2: replacement without borrowed memory

The world owns process lifetimes; `Node` exposes only `receive`. Construction
and recovery use an effect-free factory over fixed `NodeSpec` configuration
and the complete ordered local stream of **fulfilled** Save payloads. Neither
the tape, clocks, queues, chosen maps, predecessor object nor another node's
records are constructor inputs. Crash drops the old object. Recovery never
reuses it.

Incarnation starts at zero and appears only in world testimony, never in
`Input` or the protocol envelope delivered to an inhabitant. Dispatch,
desire, close, attempt and result carry `incarnation`. Send attempt/result and
message arrival/dispatch/drop retain `from_incarnation`; arrival and dispatch
also identify `to_incarnation`. An admitted old envelope may cross replacement
without changing its message identity, payload or original Send ancestry.

Spawn carries `node`, `incarnation: 0`, `input_id: null` and
`abandoned_desires: []`. Crash carries the ended incarnation, the interrupted
closed `input_id` or null, its exact unattempted `abandoned_desires`, and
nullable `cut`. Recovery carries `model: "reconstructed"`, predecessor and
resulting incarnation, `outcome`, nullable `reason`, `save_count` and
`save_prefix_sha256` (SHA-256 of the ordered Value-array serialization), with
null input and no abandoned desires. Failure stays down and consumes no
incarnation.

`arm_crash/completed_effects` records one future `(node, incarnation, input_id,
completed_results)` boundary. The whole answer closes before any effect.
K=0 crashes before its first attempt; K>0 crashes immediately after the Kth
result. The unattempted suffix is abandoned, not replayed by a successor.
An empty or fully drained answer has a between-turn crash. Refusal wins over
the planned cut; an unconsumed arm remains in the terminal account. An open
attempt or unknown outcome cannot be settled by inventing a crash.

A mid-step cut retires only the dead incarnation's frozen Tick. Remaining
ready messages and other nodes' owed ticks still run; recovery is between
completed steps. Commit results distinguish `first_claim`, `relearning`,
same-incarnation `duplicate`, and different-value `conflict`. Re-learning
preserves historical choices and does not advance distinct-slot progress.

Raft reconstructs only term, vote and surviving log prefix, then resets role,
timers, leader/candidate state, replication state and volatile commit/apply
cursors. A higher saved term clears the prior vote even before a later clear
or vote Save. Log truncation and append records remain separate boundaries.
Literal transitions and the independent vote predicate judge these rules;
noninterference and replay do not certify the fold.

Multi-Paxos requires its explicit new contract declaration. Its first Tick
in each incarnation emits `campaign_reserved` with an owned ballot before
any Prepare. Client-only traffic never activates it. A fulfilled reservation
is burned even if no Prepare escaped; the successor chooses above its local
reservation maximum, independently of remote promises. An unreserved initial
maximum round is usable, but a fulfilled local maximum makes active-proposer
reconstruction fail entirely, including acceptor/learner service.

Promise watermarks and per-slot acceptances survive. Campaigns, reports,
adoption, client allowances/FIFO, issued proposals/replies, allocation cursor
and learned guards do not. The independent account uses the incarnation at
each evidence boundary, keeps original historical certificates and send
testimony, and rejects predecessor-only receipts or client premises. Delayed
old Chosen can teach a successor through its original sender's evidence;
old Accepted testimony cannot establish conformance for a successor that
never issued its proposal.

## Historical schema 1

This grammar remains readable for retained inputs. Its `retained_state`
recovery is historical testimony, not honest reconstruction or a supported
native strict-replay recovery path. World grammar and inhabitant contract
identity are separate: a legacy Paxos declaration does not acquire replacement
semantics merely by using schema 2.

Every row has `seq`, `when`, `who`, `what`, and `why`. `when` is a logical tick.
`who` is `bench` for world facts or `node:N` for a dispatch/returned answer.
`(what, why)` selects an exact set of fields; unknown variants, missing fields,
extra fields, changed envelopes, impossible ancestry, duplicate identities,
effects before close, and continuation after refusal/finalization are rejected.

| `what`, `why` | Required fields after the spine |
| --- | --- |
| `header`, `configuration` | `schema`, `implementation`, `scenario`, `seed`, `clock`, `world`, `nodes`, `acceptors` |
| `advance`, `tick` | none; `when` advances by exactly one |
| `spawn` / `crash`, `node` | `node` |
| `recover`, `node` | `node`, `model: "retained_state"` |
| `partition`, `message` | `from`, `to`, `until` |
| `external`, `client` | `input_id`, `to`, `message` |
| `dispatch`, `client` | `input_id`, `to`, `message` |
| `dispatch`, `tick` | `input_id`, `to` |
| `dispatch`, `message` | `input_id` plus the envelope fields below |
| `arrive`, `message` | envelope fields |
| `drop`, `message` | envelope fields plus `reason` |
| `drop`, `client` | `input_id`, `to`, `message`, `reason` |
| `desire`, `send` / `save` / `commit` | `node`, `parent_input_id`, `desire_id`, operation fields below |
| `close`, `receive` | `node`, `input_id`, `count` |
| `attempt`, `send` / `save` / `commit` | desire fields; Send also assigns `message_id` |
| `result`, `send` / `save` / `commit` | attempt fields plus `outcome`, `reason`; Send also has `delay`, `send_tick`, `deliver_tick` |
| `deadlock`, `no_progress` | `ticks_since_progress` |
| `finalize`, `scenario` | `reason`, `account` |

Envelope fields are `message_id`, `parent_desire_id`, `from`, `to`, `message`,
`send_tick`, and `deliver_tick`. Operation fields are `to` and `message` for
Send; `record` for Save; and `slot` and `entry` for Commit. Attempt/result rows
retain the exact operation in their originating closed answer. A result has
`outcome: "fulfilled"` and `reason: null`, or a refused Commit has
`outcome: "refused"` and the agreement-policy reason. Current simulator Saves
complete synchronously. It does not model failed or asynchronous storage.

The header declares all node identities, algorithm names, node configuration,
and acceptor membership. World configuration fixes latency/jitter, tick interval,
and the no-progress threshold. Implementation identity is the crate/version,
full source revision, dirty status, and a SHA-256 of named source files plus
Cargo manifests/lock and the build script. The build captures this identity;
runtime capture does not consult Git. Building requires Git and the source
checkout metadata; a bare source export without them is not supported. The digest includes paths relative to the
crate and file bytes, never checkout paths or timestamps. Strict replay requires
that recorded identity to equal the running build. No hostname, capture time,
or fresh run UUID enters this deterministic tape. Optional capture metadata
belongs in a separate manifest keyed by the finished tape hash.

`finalize` is explicit; `run(until_tick)` does not end the scenario. Its reason
is `horizon`, `no_progress`, `refused`, or `interrupted`. Its account contains
`active_input`, `unreached_desires`, `open_attempts`, `queued`, `arrived`, and
`clients`, plus `due_messages`, `due_ticks`, and required nullable
`no_progress_due` for unfinished tick-phase work. Each queued item has `message_id`, `status` (`pending` or `blocked`),
and required nullable `blocked_until`. The reader recomputes the account from
the preceding rows. It does not trust a terminal summary over contrary evidence.

## Prefixes, network testimony, and replay

An empty prefix is `empty`. Other tail classes are `between_turns`,
`awaiting_dispatch`, `open_invocation`, `partial_answer`, `interrupted_drain`,
`open_effect`, `awaiting_no_progress`, `refused`, and `finalized`. These classify observations, not
unwitnessed causes. A dispatch with no answer cannot distinguish an inhabitant
hang from a host stopping just after return. An attempted Send with no result
does not prove that bytes left. Prefix interpretation never promotes a desire
or attempt into a fulfilled Save.

The decoder accepts complete newline-terminated rows and rejects a torn last
row; it does not implement journal repair. Every complete-row prefix of a valid
tape is interpretable. A malformed row is an error, not an incomplete outcome.

Send identities exist at admission, before the local result. A scheduled
envelope later arrives and is dispatched, or is explicitly dropped because its
recipient is absent/crashed. Partitions delay messages; they do not drop them.
Readiness is frozen at tick start, so a new zero-latency send waits until the
next tick. Projections preserve pending queue order. Partition comparison uses
the effective relation at the current tick, since the live map expires entries
lazily when traffic encounters them.

The reader audits the declared tick policy as well as individual row feasibility.
At each advance it freezes the ready-message queue and live-node tick order.
Every ready message must arrive or drop in queue order; an arrival must be
followed immediately by its dispatch and complete turn. Then all configured
ticks run in node order. The next advance, scenario action, or ordinary
finalization cannot skip owed work. Explicit interrupted finalization preserves
that work in the terminal account. Readiness is not retroactively recomputed
when a scenario changes partitions between steps.

At step completion the reader recomputes distinct chosen slots and the last
step that made progress. A no-progress row must report the exact elapsed ticks,
and is required exactly when the configured threshold is exceeded. Another
node learning an existing slot does not reset progress. Lifecycle rows must
change state: an already crashed node cannot crash again, and a live node cannot
resume.

Replay constructs each incarnation from fixed recorded configuration and the
fulfilled local prefix available **at that recovery row**, not final disk or
only records since the last recovery. It checks construction success/failure
and compares each complete returned answer at close, before folding its
effects. Its world uses recorded latency choices;
it does not construct an RNG, call `Simulator::step`, resend messages, or write
live storage. A changed third desire is found before the first two effects.
The report counts `uncertified_answers` explicitly. Open answers remain uncertified.
Replay checks responses to recorded inputs; whether the world supplied all inputs
owed by its policy is the projection validator's responsibility. Replay may enter the same open invocation;
there is no watchdog or claim that it can finish an originally hanging call.

`diagnose <tape>` explicitly permits a different implementation identity but
still stops at protocol divergence. The diagnostic demonstration is the Raft
unit test: a test-local observer writes role-after-receive observations absent
from the source tape into `<tape-sha256>.diagnostics.jsonl`, while replay checks
unchanged answers. Its source tape is saved beside it. It adds no inspection
method to `Node`, no protocol identities, and no annotations to the source file.

## First protocol question

`vote` is an independent Raft-specific consumer after world-schema validation.
It strict-parses known Raft records/messages, folds fulfilled term/vote records,
and checks durable support at **Send admission** for a granted vote. The request
candidate, authoritative sender, response recipient, and durable candidate must
match, and request/reply/durable terms must agree. Support can come from an
earlier turn. Two grants may share one earlier durable vote.

Initial term zero is the Raft constructor's declared default, identified by the
recorded implementation and configuration. The actual receiver can grant a
term-zero request after saving `VotedFor(0, candidate)` without a separate
CurrentTerm record, since the term never changed. The report names this origin
as `initial_state_term_zero` with `term_line: null`; it does not invent a Save.
An explicit CurrentTerm record instead yields `term_origin: fulfilled_save` and
its supporting line. A nonzero vote without the corresponding current term is
rejected. The peer-script fixture `initial-term-zero.jsonl` exercises the real
Raft receiver at this boundary; it is not a claim that an ordinary candidate
starts its election at term zero.

A higher durable term clears the old vote. Repeating the same term or a
same-term clear cannot erase its established candidate; a subsequent different
vote fails at that fulfilled record. Unknown records, missing request ancestry,
and malformed protocol evidence fail explicitly. The result establishes the
predicate on this finite tape, not full Raft correctness and not peer delivery.

Representative queries (after `inspect` validates the file):

```sh
jq -c 'select(.what == "result" and .why == "save" and .outcome == "fulfilled") | {node, record}' target/raft.jsonl
jq -c 'select(.what == "attempt" and .why == "send") | {node, parent_input_id, desire_id, message_id, to, message}' target/raft.jsonl
jq -c 'select(.what == "finalize") | .account' target/raft.jsonl
jq -c --argjson node 0 'select((.what == "dispatch" and .to == $node) or (.what == "attempt" and .node == $node))' target/raft.jsonl
```

The last query is the minimal node-view check: all local dispatches and attempts
retain their original causal identities. It is not a standalone node-tape export
format or a distributed merger.

## Independent Multi-Paxos account

```sh
cargo run --locked -- paxos-account target/calm.jsonl
cargo run --locked -- paxos-account target/calm.jsonl --json
```

`quorum::paxos_account::examine(&[u8]) -> serde_json::Value` and
`human(&Value) -> String` expose the same report as the CLI. The account shares
world validation and identity vocabulary, not Multi-Paxos Config/message/record
parsers, inhabitant state, or replay decisions. Historical no-recovery
declarations retain the pinned interpretation
`d8886526fbaa53326c66a9b282a78f7b71de63d4f877bea3de65ebefaf0866d3`.
The explicit replacement declaration selects the new independent lifetime and
reservation rules. Missing reservation evidence never silently selects old
rules; honest replacement under an old contract is unsupported.
It is a bounded account of observed evidence, not a proof of an implementation's
general correctness or future progress.

### Historical report schema 1

The top-level keys are `schema_version`, `account_version`, `interpretation`,
`source_sha256`, `world`, `coverage`, `interpretation_findings`, `choices`,
`obligations`, `claims`, `attempts`, `observations`, and
`interpretation_gap_dependencies`. Arrays and identities are deterministic.
There is deliberately no overall pass/fail field.

Certificates, proposal attempts and client/fresh counts use the world's
`serde_json::Value` equality, not serialized JSON text. Floating `0.0` and
`-0.0` are equal, including inside arrays/objects; integer `0` and floating
`0.0` remain distinct. Reports preserve the first observed representative
without normalizing its rendering. Choice and attempt order follows their
first quorum/desire boundaries, independently of hash-map iteration.
An attempt's first spelling labels its report ID, never its semantic lookup.

| Peer section | Stable meaning and fields |
| --- | --- |
| `choices` | Historical exact `(slot, ballot, value)` header-majority certificates: `id`, `quorum`, immutable `first_quorum_line`/`first_support`, and accumulating per-acceptor `witnesses`. Illegal authority, watermark or adoption never filters an observable fulfilled acceptance. |
| `obligations` | Separate configuration, agreement, validity, workload and evidence propositions. Each has `id`, `proposition`, `category`, `subject`, `boundary_line`, `verdict`, `support`, `counterevidence`, `gaps`, and `reason`. |
| `claims` | Every Commit assertion and each scoped Chosen output: `id`, `kind`, `node`, `slot`, `ballot`, `value`, `assertion`, `effect`, `local_basis`, `transitive_support`, `choice_at_boundary`, `choices_seen_later`, `ballot_paths`, and `unsupported_by_tape`. |
| `attempts` | Each authoritative proposer/slot/ballot/value assertion, even without a claim: `id`, `proposer`, `slot`, `ballot`, `value`, `first_relevant_line`, `origin`, `sends`, `replies`, `other_replies`, `exact_choice`, `same_value_elsewhere`, `slot_witnessed_values`, `world_work`, `resolution`, and `obligation_ids`. |

The only proposition verdicts are `established`, `violated`, `pending`, and
`indeterminate`. Pending requires an explicitly open world operation.
Unsupported testimony is an ordinary reason for a violated or indeterminate
evidence proposition, not a fifth verdict. Undeclared script actors do not
receive sender-contract verdicts; their visible assertions and inconsistencies
remain reportable. Their complete positive evidence chains can still establish
knowledge, while undeclared initial knowledge prevents absence-based negatives.

Unavailable premises are located, not inferred from an `indeterminate` label.
Parse uncertainty cites actual finding IDs in `gaps` and the dependency table.
Non-parse uncertainty uses `unavailable_premises`: entries name the `premise`,
its `support`, `counterevidence` and real `gaps`, with `nodes` when a declaration
or initial state is unavailable. Contradictory first-quorum reports appear in
outer `counterevidence` as well as the unavailable map dependency. Later
cumulative-count uncertainty retains the original conflict/gap and allocation
boundaries, even if a later campaign has a determined map. Reasons identify
the unavailable premise rather than merely restating the successful invariant.

`coverage.nodes` names each declaration, its `covered`/`malformed`/`undeclared`
contract, parsed Config when available, initial-state coverage, and header
acceptor status. The header acceptor set alone defines global certificates;
covered proposer rules use their own declared acceptor set. Well-formed set or
suffix disagreement is a configuration violation, not an interpretation gap.
Per-node activation and initial-round differences are legal.

`world` contains `valid_rows`, `total_rows`, `valid_prefix_bytes`, `tail`,
the unchanged world `account`, `stopped`, and `error`. A malformed world row
sets `error: {line, reason}` and retains the last valid world prefix; it does not
change `Tape::read` or fabricate suffix identities. `source_sha256` still hashes
the complete original input, including the bad suffix. Protocol shape faults
instead leave the world prefix intact and allow later readable facts to count.

### Boundaries, origins, and evidence

Claim `assertion` records `desire_id`, `input_id`, `desire_line`, answer
`position`, and `close_line`. `effect` records `attempt_line`, `result_line`,
`outcome`, and `status`. Admission is the attempt: unreached assertions have
null knowledge propositions and no invented choice-comparison boundary.
An admitted but refused Commit retains its knowledge judgments. A later
desire stranded behind a refusal has state `unreached/refused`, not pending,
even if finalization preserves it in the world's terminal account.

Commit's `ballot` remains null. `ballot_paths` keeps separate exact-ballot
Accepted quorums and Chosen paths, including failed alternatives. Recursive
Chosen paths reference `knowledge_evidence` observations at the sender's
earlier Send admission. Accepted support requires a matching fulfilled Save
before that reply's Send admission; a later Save cannot repair an earlier
claim. One complete alternative establishes support without erasing failed
alternatives. Eligibility and conformance stay adjacent, never proof filters.

Learning a slot/value and announcing a completed proposal are separate
transitions. A learner that later completes its own proposal for that value
suppresses the duplicate Commit but still broadcasts Chosen to its configured
learners. Further Accepted replies for that exact completed proposal do not
repeat the broadcast. For receiver conformance, matching Accepted inputs count
only when dispatched after the close of the answer that first issued the exact
proposal. An earlier dispatch is not carried forward; a later dispatch from
that same acceptor can count. A reply sent before issuance but dispatched after
that close still counts. This timing rule does not filter either claim
proposition: earlier received testimony remains eligible for header-based
local and transitive evidence.
Only unreadable peer inputs dispatched after issuance can leave a below-quorum
receiver judgment indeterminate, and each cited gap must exist in the
interpretation findings. Earlier peer findings and malformed client inputs
remain in the report without making that proposal's reply count uncertain.

Attempt `origin.kind` is `adopted`, `fresh`, or `undetermined`.
`allocation_line` is the close containing the first Accept desire; its
`first_desire_line` and `first_desire_position` preserve within-answer order.
An unclosed allocation consumes nothing. Repeated broadcasts share one
proposal; refusal does not undo a closed allocation. Only the same slot/value
in a determined immutable first-quorum map receives adoption credit.
The first encounter counts distinct individually valid Promise senders even
when their reports contradict. Such a quorum can establish the Phase-2 gate
without determining an adoption map; later consistent subsets cannot replace
it or restore map-dependent adoption, FIFO or drain credit.

An adopted origin also exposes `acceptance_ancestry`: each relevant entry in
that frozen quorum joins its original Promise dispatch to the source Send
admission and exact earlier fulfilled acceptance Saves at that acceptor.
`selection` proves adoption separately from these `paths`; lower-ballot
competing entries and failed history joins remain explicit. A later Promise
or Save cannot repair the original basis. An undeclared script's positive
Save chain can establish ancestry without an initial-state contract. Missing
ancestry never revokes observed adoption or consumes a client allowance,
and prior choice is not required for adoption.

For allocated non-adopted origins, `client_count` exposes `available`,
`allocated`, and `certain`. Counts are per proposer and exact JSON value.
When uncertain, counts are observed lower bounds, not granted allowance.
Adopted and unclosed origins have null `client_count`. A client-only parse gap
can make counts/FIFO uncertain without making a known fresh origin unknown.
An undetermined first quorum/map makes origin undetermined; from that closed
allocation, consumption of every later value remains uncertain with no
within-campaign restoration. A known missing quorum instead yields fresh
origin and violates the Phase-2 gate and adoption's required quorum premise;
it is not an unavailable map and earns no adoption credit. An earlier closed
unreadable Send can instead hide a Prepare: missing-campaign/map conclusions
then remain uncertain with that finding's ID. Known campaigns, frozen maps
and independently witnessed activation failures remain intact.

Every header acceptor appears in `replies`, including no-reply observations.
Mismatching/duplicate replies and other senders or recipients remain explicit.
A Nack joins an attempt only through its actual Accept request ancestry;
Prepare ancestry is campaign testimony, and a script trigger stays unattributed.
Misdirected Nacks do not become replies received by the proposer.
`exact_choice` names only the exact tuple, `same_value_elsewhere` names other
ballots with the same slot/value, and `slot_witnessed_values` contains only
certificates for different values at that slot.
`resolution.exact_choice` and `resolution.world_open` are independent; its
display `state` prefers `exact_choice`, then `world_open`, then `unresolved`.
An empty world without a certificate is unresolved intent, not pending work,
client completion, or permanent defeat.

For each pair of conflicting certificates, `conflict_explanation` checks the
account itself at the second certificate's first-quorum boundary. It traces
the first supporting Saves, their request/Promise ancestry and relevant
durable history. A causally relevant agreement/validity failure or an actual
participant's header-acceptor-universe mismatch explains the conflict; a
failure on another slot, unrelated actor/operation or later boundary does not.
Pairwise-only configuration differences are not a substitute for this causal
join. Header certificates and conflicting-choice violations remain visible
even when a declared-universe mismatch explains them. If the history is fully
covered but no explaining predicate failed, `unexplained_conflicting_choices`
reports a missing or overgenerous account rule, not protocol tolerance.
Unavailable relevant configuration/history leaves this self-check
indeterminate with located dependencies, without hiding either choice or
weakening claimant evidence under the header universe.

### Interpretation gaps and reproducible evidence

Each interpretation finding has a causal `id`, `kind`, `node`, `first_line`,
all `occurrence_lines`, `world_identity`, `failed_shape`, `reason`, and
`affected_premises`. Scope follows declarations and world boundaries, not JSON
resemblance. Copies of one logical item share one finding; identical unrelated
items do not. Malformed Config does not remove its actor from parsing scope.

`interpretation_gap_dependencies` is the reviewable dependency table. Every
row names `finding_class`, `first_boundary`, `identity`, `affected_premises`,
`affected_propositions`, forward `propagation`, required `restoration`, and
the `report_fields` exposing those limits. Its six classes are configuration,
client input, peer input, output Send, output Save, and fulfilled Save.
An unfulfilled unreadable Save does not alter durable state. A later explicit
watermark can identify current state without repairing unknown history.
A later matching acceptance can support a later reply, not an earlier one.
`no_conflicting_choices` needs readable fulfilled-save and initial-state
coverage; two readable conflicting certificates still establish violation.

`check-paxos-account.sh` requires a retained-evidence directory and the exact
interpretation file named by the report. It replaces only generated account
evidence plus the existing Calm/Slice-2 generated directories.
The original retained tapes and checksums are read-only inputs, never recaptured.
`QUORUM_ACCOUNT_REVIEW_EVIDENCE` optionally supplies a checksummed review
directory containing the inactive-campaign pair and continued-contradiction
probe; the command preserves those inputs and verifies their repaired
judgments alongside the self-contained regressions.
`QUORUM_ACCOUNT_AUDIT_EVIDENCE` optionally supplies the fixed audit bundle.
Its checksummed learned-then-own-quorum, header-mismatch, signed-zero control
pair and five honest-history samples are read-only inputs. Certificate joins
use the same value equality rather than textual number spelling.
If that bundle includes `SHA256SUMS.postaccept`, the command also checks its
early-Accepted/control tapes and probe source without changing them. The pair
must have established receiver conformance while preserving early testimony
in claim evidence. Self-contained regressions additionally cover a whole early
quorum, a repeated member after issuance, and pre-issuance Send admission with
post-issuance dispatch, plus unreadable replies on each side of the issuance
boundary.
The optional `SHA256SUMS.timing` manifest supplies the immutable prequorum,
repeated-member, same-tick, delayed-dispatch and unreadable-input controls.
Its malformed-client probe must retain the client finding while establishing
receiver conformance at line 138 with no reply gap.
The command also requires every indeterminate obligation to carry a real gap
or located unavailable dependency.
The command runs the existing regression checks and independent counterexamples,
judges every retained receiver tape and adoption probe, checks deterministic
JSON/human output and original one-based citations, and writes:

- Per-input `.report.json` and `.human.txt` reports.
- `judgments.json`, with all retained/counterexample outcomes and cited findings.
- `retained-judgments.json`, covering Calm, the chosen-before-known cut,
  unsupported owner, and real adoption history.
- `review-judgments.json` and `review-inputs.sha256` when review inputs are supplied.
- `audit-judgments.json` and `audit-inputs.sha256` when audit inputs are supplied.
- `postaccept-judgments.json` when the post-acceptance audit manifest is supplied.
- `timing-judgments.json` when the timing audit manifest is supplied.
- `interpretation-gap-dependencies.json`.
- `manifest.json`, `source-manifest.sha256`, and `retained-inputs.sha256`,
  fixing the source base/status, interpretation and original evidence identities.
- `validation.txt` and `SHA256SUMS`, including the finished validation transcript.

## Boundary

No Duel, honest recovery, socket adapter, physical WAL, distributed merger,
timeout-policy redesign, or Apply witness is included.
`recover` preserves the old flag-flip behavior and explicitly labels it
`retained_state`; its tape is not evidence of correct restart behavior. Future
recovery must rebuild only from fulfilled Save records and discard volatile
memory. Future storage adapters must block on unresolved Saves and stop the
incarnation on failure; this slice tests missing-result prefixes without adding
a failing-storage subsystem. Expected agreement refusals are now returned
errors with recorded results, rather than unwitnessed world panics.
