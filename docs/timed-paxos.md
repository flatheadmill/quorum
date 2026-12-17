# Timed Multi-Paxos: authority and transfer

The schema-3 algorithm `multi-paxos-time/1` has no active-proposer setting.
The schema-2 algorithms and `paxos-account` retain their original meanings.
Use a single build for capture and strict replay:

```sh
cargo build --offline --locked
q=target/debug/quorum
$q P.orphan.0000 > orphan.jsonl
$q timed-paxos-account orphan.jsonl
$q progress orphan.jsonl
$q prefixes orphan.jsonl
$q replay orphan.jsonl
```

The revision B declarations cover 16 P.cold, 32 P.failover, 8 P.orphan,
24 P.dead-campaigner and one each of P.sparse, P.hidden-one, P.hidden-two
and P.nack-first, plus 168 P.churn and 168 P.immediate. Compact declaration
lines without LF are the opening marker hash inputs. The five disjoint
files hold 420 identities, including diagnostics, not 420 success claims.

**Colocated service.** In cold starts the last Start is part of the opening.
For the paused rows withhold the first rank-zero Wake at 9: pause after
advance 8, resume after 9, require the one actual Wake at 10. For clean
crashes at 40–43, test old service and the two survivors’ last contacts
through the drain before crediting fresh service. Neither case has a
client. The orphan instead cuts the client turn itself, owes adoption,
and has separate acquisition and knowledge bounds.

**Staggered race.** P.churn names no winner. Start and crash 0 at zero,
start 2 at zero and 1 at s = 11−δ. The Start registrations are due at
s+20 and 31. A pause withholds the declared fire even if the original arm
has already been replaced. Read `trace.contenders` for the opening arm,
deliveries through Wake selection and any resulting reservation. Compare
.0008 (pause after replacement), .0080 (replacement after resume) and
.0072 (two launches). A message can displace a due registration before
Wake selection. It cannot itself start a campaign.

Each contender can reserve at most once. Check all Ready epochs against
their own fresh reservation, two live voters’ durable promises, immediate
and continuing testimony, and any loss or higher rival. Losing quorum
capacity disqualifies a proposer but does not show it stopped acting as
owner. `acquisition.open_ready` counts Ready sites before filtering for
eligibility. Other owners must have stepped down or died with no later
heartbeat **send**; later delivery of an earlier send is harmless. Only a
unique sustained epoch by max(s+20,31)+7 earns authority. Tick 150 closes service;
the next three advances do not extend the outcome window.

**Immediate control.** Pair P.immediate with P.churn by suffix. Keep
the opening, pause, draw rule, bound and owner test. Only the header
configuration with `immediate: true` disables Idle campaign grace and
sets acquisition to now+1 on preemption. An Idle proposer still learns
the ballot floor. Fresh checked serving contact still renews patience.
Every admitted Send consumes its own draw; divergent traffic need not
match the other history.

`trace.first_timer_change` cites the first altered timer decision. It is
not a failed obligation. Read `diagnostic.result` for the bounded
acquisition hit or miss. A second launch by one contender can violate
the trace budget before the acquisition deadline; see
`first_failed_obligation` and the separate `acquisition_failure_line`.
A late Ready can be transient or continue serving: compare
`diagnostic.late_ready` with `acquisition.sustained`. Neither extra
campaigns nor periodic traffic are unresolved client work.

Only fully observed diagnostics with established premises and consistent
answers count. Report every row and require at least one real acquisition
miss. An account fault, extra launch or incomplete host tail cannot
supply that miss. Count only `verdict: diagnostic`; a wrong dialect or
an account fault on an otherwise complete valid script leaves the verdict
`not_established`. A failed host premise gives `no_conclusion`.

Why the launch count can mislead: with only two live voters, a displaced
proposer's own Promise must reach the rival before its ready heartbeat
can come back. Those two legs cannot beat a one-tick reacquisition.
The observed repeated launches and misses therefore coincide in these
races, but are separate judgments. Withhold the last heartbeats from
an otherwise timely owner and it can miss without a second launch.
These controls make no general liveness claim.

**Split authority.** P.dead-campaigner offsets belong to the completed
effect cut of 1, not the old death at 40, a timer deadline or the winner.
The runner uses the registration after the first drain to arm that Wake
without looking ahead. The reader separately checks its input and life,
the ordered 3/4/6 results, abandoned suffix, and 2’s receipt of the
announcement by cut+3. Any promises made on those Prepares are visible,
not hidden preemption credit. The original row stays relative; `anchor`
and `interval` in the report give the witnessed absolute coordinates.

P.hidden-two exposes only (5,2) at 4 and (7,2) at 5 before recovery.
Those two promises set a ceiling on preemptions, not a required count.
P.nack-first checks the simultaneous launch, the two Prepare dispatches
at voter 3, the Nack tied to the second request, and a single replacement
at tick 22. The announcement at 23 cannot purchase another grace period.

**The last owned ballot.** In `P.exhaustion`, all three members vote
and learn. Only 0 and 2 propose, starting at round `u64::MAX`. Crash 0
after Start and hold 2→0 until advance 25. Rank 1 stays rank 1: 2 wakes
at 20, reserves (MAX,2) and reaches Ready at 22 on votes from 1 and
itself. Crash 2 at 24, then recover 0. The opening follows advance 25.
No traffic to live 0 and 1 needs a drain.

Read `trace.campaign` for the three delayed inputs to 0 in its new life:
announcement, Prepare, heartbeat. The announcement replaces the initial
arm of 33 with 34. The Prepare still requires a durable promise and
reply. The heartbeat leaves the deadline at 34. The reply to the dead
owner drops at 26.

`acquisition` checks a role transition, not a deadline for new authority.
The maximum ballot that **0 received** outranks (MAX,0). At 34 require
a serviced Wake and an empty answer, not mere silence. No reservation,
Prepare or new registration follows. After advance 60, attempt recovery
of 2. Check `trace.reconstruction` for its own fulfilled maximum
reservation, failed construction and no new Start. Observe through 63.

`acquisition.inferred_role` is an inference from local evidence and the
serviced Wake. The tape cannot distinguish private arithmetic that gives
the same answer. No message reaches 0 after 34. Separate transition tests
continue its recorded life with a same-ballot Accept and Chosen, check
that later contact cannot revive the proposer, and distinguish an own
reservation from a remote promise. Above (MAX,0), node 2 can still
reserve (MAX,2) without incrementing the round. With a lower starting
floor, node 0 above (MAX−1,2) must carry once into (MAX,0).

Exhausted is not Dormant. A started proposer still queues each Client
occurrence, but cannot allocate, campaign or rearm. There is no later
legal ballot to expose the queue, and a crash discards it. An empty
answer cannot distinguish retention from silent discard. The account
infers the live FIFO from the inputs. An off-script check sends two equal
Clients after the Wake and reports both as pending, without supplement
credit. If a replacement takes an equal Client, only its own occurrence
can be in its FIFO. The report lists earlier inputs outside the live
queues separately and leaves overall work not established. The declared
history has no Clients.

**Healing and missed learning.** Two supplements use proposers and
learners 0, 1, 2 and acceptors 3, 4, 5. In both, 2 crashes after Start.
Both use unit delivery. Neither earns matrix credit.

In `P.heal`, hold 0→1, 1→0 and 5→0 through advance 34. Give 0
`old` at 12 and `interrupted` at 21. The first value is chosen. The
second gets slot 1, but the Nack from 3 at 23 displaces its owner.
The new (2,0) campaign reaches Ready at 34 with 3 and 4. Its slot 0
comes from a reported (1,1) acceptance, not a new client.

Read `setup.release.batch` in admission order. Advance 35 releases
the entire batch. Four answers from 5 to 0 are interleaved with other
traffic. The first three answer the (1,0) Prepare and two Accepts.
The Nack carries no slot. Follow its request to the interrupted
allocation and its backing to the promise at 21, not the latest disk.
The fourth is a (2,0) Promise after Ready. None reopens adoption.

The tape shows four empty answers, not a view of private state. The
account derives the same grace and outstanding duties at each. A stale
Accepted counted just by value could still finish at 36. Check the
input: 4 completes the new certificate after 3, not 3 after 5.
The old allocation stays in `open_work.historical`; no requeue.

The marker follows advance 35, after 1 has stepped down. Three fresh
Accepted messages are still in flight, due by 36. Check continuing
service by 0 through 100 and observe host debts through 103. No claim
of progress across the partition and no new learner knowledge requested.

In `P.heal.learner` there is no partition. Client v arrives at 12.
Chosen to 2 drops at 15. Recovery at 20 and regular heartbeats do not
teach 2 the value. Check `setup.absence` through 40 before requiring
progress. Crash 0 at 40, then open the interval with 1–5 live. Check
the old drain by 43 and directed links through 171. Require 1 to serve
by 70, both learners to know v by 79 and service through 171. Observe
debts through 174. A hold starting at 171 must still be checked at
advance 172. An extra hold starting at 172 fails the script, not the
link premise. Learner 1 keeps its original Commit in the same life.
Learner 2 needs Chosen under the successor's adoption in its new life.
If 2 already committed by 40, report that early Commit as a failed
absence check, not as a missed deadline for the later campaign.

In both histories the account supplies proposal turns, durable supports,
votes and Commit ancestry. The reader checks the fulfilled sends on the
tape through the observation tail: one Accept to each voter at issue,
one Chosen to each learner at completion, in role order. No retry is
due. Even a proposer that already knows the value must finish the new
proposal and broadcast once. If the account accepts a different batch,
`trace.batch_error` identifies the first mismatch.

The histories cannot show what the proposer would do with a late
Promise reporting a slot unseen at Ready. A separate literal supplies
that report and checks both the empty answer and the next allocation.

**Retries across two outages.** P.retry uses unit delivery. Node 0 is
the only proposer. Nodes 0, 1 and 2 learn; 3, 4 and 5 vote. Crash 4 and 5
after Start and again after the client at 20. Recover both at 11 and 22.
One interval row binds both windows. Read the first opening just after
the recovery Starts at 11, the second at the end of the recovery turns
at 22. There is no old backlog at either point.

All six are required on [11,19] and [22,50]. Observe host obligations
through 22 and 53 respectively. Neither tail extends membership past
its window. At 19 no delivery or due registration remains. The second
outage is not part of either progress claim.

Each certificate crosses its own opening. Compare the request, fulfilled
Save and reply dispatch of 3 with the first matching answer to the retry.
Prepare at 9 and Accept at 20 each reach only 3. At 17 and 28 retransmit
only to 4 and 5. The Prepare quorum dispatch at 19 establishes authority;
there is nobody else to heartbeat. The Accepted quorum at 30 discharges
the one proposal for slot 0. The proposer commits locally and sends Chosen
to all three learners. Self-delivery at 31 must not duplicate its Commit.

Read `acquisition` and `phase_two` for the separate premises and attempts.
`trace` lists observed reply chains and reservations even if the account
has stopped at a wrong answer. Those observations alone cannot certify a
retry. A fresh ballot could also reach quorum at 19. It would not have
the reply from 3 on the original attempt. A missing send is not a late
delivery. Check the entire Wake answer: the right Accepts alongside new
Prepares still fail the second phase.

An eager proposer can send again while processing the first reply,
before the recovery turns finish in the same tick. That traffic makes
the required empty opening impossible. Report failed setup, not a
late network: the host still owes actual delivery, never a zero-tick
round trip. If the original Accept was absent at the second opening,
report the observed Commits without inferring a knowledge violation
for a window that never opened. This supplement earns no matrix credit.

**Returning proposer.** The 16 P.return supplements pair each unpaused
network with two histories of node 0. The even suffix cuts after just
the reservation at 9. The next suffix adds an immediate recovery and a
second reservation-only cut at 18. Neither life sends. Both histories
recover 0 again at 40, then mark the interval **after** Start. Outstanding
traffic drains by 43; outcomes end at 168, host obligations at 171.

Read `setup.returning` for the records and reconstructed watermark.
In both histories `setup.incumbent` needs an earlier reservation and two
distinct durable Promise replies making 1 Ready at (1,1) before 40.
Service starts on that same input. The return changes the question:

- Low, (1,0): `continuity` follows that very epoch through 168. Check its
  contact with the new life of 0 by 47, including the renewed registration.
  The send can precede the marker. No new campaign is allowed.
  `acquisition` is not requested and the old epoch is not a fresh winner.
- High, (2,0): the old authority cannot renew 0’s patience. Require one
  new (3,0) campaign, a new durable quorum, acquisition by 56 and continued
  service. The previous owner must actually step down. Loss of voting
  support alone is not a local step-down. Check `trace.displacement`:
  1 must keep serving both peers until that step-down. A lower heartbeat
  must reach the returned 0 before its new reservation, with no change
  to the registration. A takeover after silence could meet the deadline
  without telling us anything about the saved ballot.

In both cases `trace.return_arm` must be 49. Meeting an upper bound
does not distinguish a shortened Start timer. The low history alone also
cannot show that 0 consulted its saved ballot: it would renew on (1,1)
even if it forgot (1,0). The high history makes the difference visible.

Neither history has a client or allows a retry. `supplement.verified`
requires the declared opening, host, authority, trace and work checks
together. These pairs test two specific saved histories, not general
availability after recovery.

**Separate controls.** P.availability crashes two voters. The evidence must
show the missing majority and no authority. P.broken-start suppresses all
three Start publications at the inhabitant boundary, not in the scheduler.
Strict replay reproduces the omission; the independent account rejects it.
Three empty Start answers under an established premise constitute a violated
acquisition, not host lateness. See `supplement.verified` for the expected
contrast, not a success count. Neither control is a matrix cell.

P.queue is a separate non-credit sparse discriminator: the successor receives
x3, y, x3 before Ready. The old x3 belongs at slot 3, the three new occurrences
at 4–6 in that order. An asymmetric literal, not this palindrome, tests FIFO
direction.

**Reading the evidence.** Rows in the reports are one-based. A Site names
a line, synthetic tick, node, incarnation and input. The timed account
checks the prefix without calling the node, its timer publisher, or a
scheduler. It checks ordered answers at desires and close, but gives credit
for persistence, transport and knowledge only at fulfilled results. In a
full-answer crash the cut's input ID, not the abandoned suffix's null ID,
identifies the input. Each packet names its original Send and, for replies,
the incoming request. A proposal points to its client dispatch and, when
adopted, the reported acceptance. Distinct Accept supports are not the same
thing as an Accepted quorum dispatched to the proposer or a learner Commit.
An opening may therefore have pending traffic rather than a completed choice.
The account stops at the first inconsistent answer. A consistent prefix is
not a success judgment.

**Boundaries.** Progress checks the script and opening separately from live
host service. The host still owes the observation tail; acquisition, work
and knowledge get no extra time. A service epoch needs a fresh reservation,
matching Promise quorum and immediate and periodic testimony to other
configured proposers, even dead ones. Owner death, loss of quorum capacity
and dispatched local preemption are distinct witnesses. An already sent
heartbeat can arrive after its epoch ends. Current work names only the
declared occurrences, not every old unlearned proposal. The literal tests
and the projection adversaries are not additional matrix cells.
