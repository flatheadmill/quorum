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
and P.nack-first, plus 168 P.churn. Compact declaration lines without LF
are the opening marker hash inputs. The four disjoint files hold 252 of
420 identities. There is no claim about the
remaining cells or general liveness.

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
