# Resume normal service

You replace a Multi-Paxos proposer. A customer wants a new entry. The
previous customer has a question about the old one. Play before you read on.

From this directory:

```sh
cargo run --quiet --locked --offline -- play
```

You can enter `raw` to read the complete local transcript. There is no
hidden coin toss. We play your move in **both** histories. The reveal
uses one-based JSONL lines (the tape's `seq` starts at zero).

## After playing

Run the lab here with `cargo test --locked --offline`. The repository's
root test command doesn't run it. These are experiments, not additions
to the frozen evidence matrix.

* **Who could tell?** [Ask every process](#ask-every-process) before
  opening [the letter](#the-unopened-letter). The private view in
  `glass` is a second compilation. The altered players in the game are
  doubles. Neither gets to testify for the ordinary implementation.
* **Did both vote? Did both still hold the vote at once?** Follow
  [six clocks](#six-clocks), [a refusal](NO-OVERLAP.md) and
  [an ignored reply](#the-receipt-in-the-margin). A path proves an
  order. A missing path doesn't prove the reverse can run. [Missing a
  Tick](ABSENCE.md) asks what changes if we also know the world's
  delivery batches and which shared bells a process missed.
* **Who goes first?** [Take a number](#take-a-number) at
  [two desks](#two-desks). Then try to generalize [the second
  copy](#the-second-copy) to [an older term](#two-copies-of-an-older-entry).
* **Can this desk read the book?** [Missing pages](#missing-pages)
  takes away the dense, no-repeat assumptions of the first counter.
  [The quiet shelf](#the-quiet-shelf) and [the last letter](#the-last-letter)
  use recorded time. Silence through the end of a film isn't forever.
* **How far did the host get?** [Where did the pen stop?](#where-did-the-pen-stop)

Two questions can use the very same film. The messenger and stubs
quartets coincide; the original second copy is the Raft desk's
`raft-1-false`. Don't count captures as independent runs.

## Ask at an isolated desk

In the recorded-time ticket experiments, run
`cargo test --locked --offline old_ticket -- --nocapture` here.
These are observations of choices, not a working customer service.

* `old_ticket`: ask for two old numbers. The same desk knows only one.
* `two_bobs`: three requests get no immediate action. What happens
  when contact returns? What if the desk restarted first?
* `cy_gap`: Cy is in the book. One missing page leaves three possible
  ticket numbers.
* `old_zero`: an isolated leader saves an order that later loses its slot.

[Three prices for remembering](PRICES.md) asks what a desk can discard
if it still owes you an answer.

Then open [The thirteenth letter](THIRTEEN.md) for `one_letter` and
`silent_second`. A vote reaches you. Does it reach the next proposer?

## The experiment


```sh
cargo test --locked --offline
cargo run --quiet --locked --offline -- capture target/rooms
```

Choose a fresh output directory. The 22 tapes each have an account
(`.report.json`), the replacement proposer's entire life (`.chair.json`),
and its transcript through **receipt of the second distinct Promise for
[3,0], before answering** (`.stop.json`). That stop is recognizable in
the chair, not a cut selected by watching someone else's disk. `play.json`
is the transcript shared by all eight plays. The per-tape files are for
inspection after playing; their names are not evidence for the player.

This is a finite family. Two compatible histories disagreeing about a fact
refute an answer based on that view. All the histories we tried agreeing
would not prove that no other history fits.

## Two questions

In the four-room families, the predecessor finishes three sends. Voter 1
saves the old acceptance. Voters 2 and 3 each die immediately before
or after their own acceptance is saved, before either can reply. The
two digits tell whether **2, then 3**, saved. Delay the old message to 3
one tick to get two separate crash opportunities. Both drains finish
before proposer 0's replacement is born.

In `heard-*`, all three voters receive the replacement's Prepare. In
`missed-*`, 3 returns a tick later, after that Prepare was dropped but
in time for Accept. With 1 reporting the old value and 2 reporting none,
the chair must carry the old value for slot 0. If we only admitted
histories in which 3 had not saved, we'd say the old ballot had lost.
Now admit 01. The chair's entire transcript at the stop is unchanged.

```sh
cd target/rooms
cmp missed-00.chair.json missed-01.chair.json
cmp heard-00.stop.json heard-01.stop.json
```

In the missed pair even the complete life files compare equal. Yet the
old ballot won **before takeover** in 01 and never won in 00. In the
heard pair a third Promise distinguishes the histories after the stop;
the ordinary proposer ignores it. All four rooms in each family agree on
every post-turn portrait. In each, ordinary service preserves the old
value and puts the new request in slot 1.

### The other moves are counterfactuals

`player-*` runs the same two missed histories per move. The stage double
changes just the replacement's response at the stop. Strict replay must
succeed with the declared double and **fail with the ordinary factory**.
No experimental policy is installed in Quorum.

* **Reuse** slot 0 and crash after sending. In 01 the second, incompatible
  majority forms at the second fulfilled acceptance of the new value.
  No Commit crosses the seam. The account catches the conflict.
* **Commit** without voting and crash. Proposer 5 has a new request and
  hears first from 2 and 3. In 00 it legitimately chooses the new value.
  The bench refuses 5's conflicting Commit; it does not fulfill two.
* **Wait** for the missing third reply without asking again. At tick 15
  the inbox is empty and the new customer is still waiting. This is
  a finite observation, not a general liveness theorem.

## The other clock

The two-send twins start from the ready control, cutting proposer 0
after sends to 1 and 2. Restore 0 immediately. Only 2's save varies.
Unlike the game, this choice can happen **after** takeover but before
the replacement campaigns. Don't substitute one question for the other.

* `Early-0/1`: 2 answers second. The Promise differs, but merging the
  reports leaves the same private state in the very turn that received it.
* `Third-0/1`: briefly hold 2's reply. The decisive letter arrives
  third, after the campaign has frozen.
* `Late-0/1`: restore 2 after its Prepare was dropped. Even the complete
  raw input histories and requested effects across the bench agree. The
  original volatile controls, in contrast, expose different input IDs.
* `NoCustomer-0/1`: the same late return, without the new customer. Ask
  at the same tick 13 from a different proposer, 5, with ballot [3,5].
  Now voter 2 discloses the old vote. In Late, serving the new customer
  made all three voters report [3,0] for slot 0. The durable histories
  still differ.

## What was inspected

Captures use the library's Simulator, its native factory (or the declared
player wrapper), strict replay and the independent account. The experiment
also joins first majorities directly to distinct fulfilled Save rows.
The ordinary node is not patched. To inspect private fields, this isolated
crate compiles the same source a second time with a read-only accessor
appended in Cargo's output directory. Portrait replay starts with the
actual construction records and checks each answer against the tape.
State 0 is at birth; subsequent states are after receive and **before**
draining effects. Counterfactual chair files omit portraits.

`voter-2.json` shows identical dying portraits, different construction
records, and live states converging on the next acceptance. Its forks
replay the same local prefix through the production factory, then ask one
additional question on each fresh copy. Repeating the old Accept and
asking a higher Prepare separate the restored states at birth but not at
the end. Those are probes, not fabricated rows in the tape, and not a
proof about all possible continuations.

## Ask every process

Run `cargo test --locked --offline what_would -- --nocapture`. A digit says
whether voter 2, then voter 3, saved the old request. Voter 1 always did.
Only 00 lacks an old majority. At each cut, rebuild all six processes from
their own fulfilled saves. Join histories with identical reconstructed states.

    before       00 01 10 11
    one vote     00 01 10 11
    majority     00+10 01+11
    unanimous    00+01+10+11
    end          00+01+10+11

The votes here are for the new ballot carrying the old request. At its
majority, even a historian holding every reconstructed state can already
mistake no old majority (00) for an old majority (10). The third vote
is unnecessary to choose the value. It removes the last distinction
from these states. The original save streams still tell the stories apart.

This happens in both families, whether or not the third Promise arrived.
At the end the live portraits also agree within each family, with 4 down.
These are observations at matched cuts, not claims about the entire host,
in-flight mail, every possible continuation or a physical restart.

## The unopened letter

```sh
cargo test --locked --offline unopened -- --nocapture
# Optional: repeat with a fresh destination to keep the 24 tapes and sidecars.
RESUME_MAIL_OUT=target/mail cargo test --locked --offline unopened -- --nocapture
```

Voter 3 sends a Promise to 0 at tick 7. Hold the return link until
tick 16. Meanwhile, 0 hears from 1 and 2 and carries the old value
forward. Delay its outbound messages to get all six orders of the new
slot-0 votes, one per tick at 9, 10 and 11. These are new Heard schedules,
not edits to old captures. Each order runs in all four rooms.

In order 123 the third vote collapses the last distinction, as above.
In 231 and 321, the second vote does it. Voter 1's old vote was constant.
In these four rooms, what matters is **the later of 2 and 3**, not the
ordinal of a majority or the arrival of unanimity. The live voter has
already changed state by the time its answer closes. On either side of
its fulfilled Save row the live portraits agree with each other. It's
the reconstruction from disk that can change at that row.

Now watch two letters from voter 3 overtake one another. Its answer to
5, sent at 14, arrives at 15: slot 0 at [3,0] in all four histories.
Only then does its older reply to 0 arrive. In 00 it reports no vote;
in 01 it reports [2,0]. In both rooms 1 had already told 0 about [2,0].
The old letter distinguishes an earlier majority from a lone vote.
It doesn't change the current proposal.

    What can distinguish the rooms?        end of 15       end of 16
    six original save streams              00 01 10 11     00 01 10 11
    six reconstructions                    00+01+10+11     00+01+10+11
    all live portraits                     00+01+10+11     00+01+10+11
    pending envelopes                      00+10 01+11     00+01+10+11
    chair's inputs since birth             00+01 10+11     00 01 10 11
    chair's answers                        00+01+10+11     00+01+10+11

Each row compares the indicated information across rooms **within one
order**. Live and reconstructed states aren't being equated with each
other. These are historian's cuts, never observations supplied to a node.
At 16 the queue is empty. The earlier Promise is the only differing
input of 0 between 00 and 01. The node decodes it, but the campaign
already has a quorum; it returns no desires and retains no change.
Perfect recall of the input would now settle a question that inspection
of every current node still cannot answer.

## Before my time

Run `cargo test --locked --offline before_my_time -- --nocapture`. Set
`BEFORE_OUT` to a new directory if you want the two complete tapes.

One always saves at 4. Zero returns and receives a new request at 5.
Two dies just short of saving. Three dies just after saving. We swap
which of those last two voters receives the old Accept at 4 and which
receives it at 6. Neither replies before dying.

In both films the replacement receives reports of the old acceptance
from One and Three. That is enough to say **yes, the old ballot won**.
Was it already won when I took your new request? In one film yes, in
the other no. A vote on behalf of a dead campaign can still arrive.

Compare the replacement's complete input, output and portrait history,
all six ordered lists of fulfilled record payloads, and even the whole
encoded tape from tick 7 onward. Each comparison is equal. The prefix
of the world tape dates the choice. The two votes alone don't. A
candidate's ballot number orders campaigns, not the physical arrivals
of requests from earlier campaigns.

The before/after question here is about the simulator's recorded order.
These are not two inconsistent application orders. The new request comes
second in either film. We have not given real machines a global clock.

## Six clocks

For the reverse question, see [Did the two votes miss each other?](NO-OVERLAP.md)
Follow the equal submissions in [Who supplied the value?](STUBS.md)

**Can a ballot win without a majority ever holding it at once?** Try
`cargo test --locked --offline six_clocks -- --nocapture`. Set `CLOCKS_OUT`
to a fresh directory for the world tapes (`.jsonl`) and the three sets of
local lanes (`.json`). Only the tapes are replay inputs. All the new films
use the ordinary simulator, strict replay and the independent Paxos account.

### Shuffle

The two dying voters in *Before my time* can tell those films apart.
Count Tick inputs in life zero: three versus five. Here we keep every
Tick but give the machines one every ten world steps. Zero sends the
old Accepts and dies at 12. Deal five cards into steps 13 through 17:

* 1, 2, 3 receive their old Accepts and die without replying. One and
  Three save. Two dies just short.
* R: Zero returns. C: Zero takes the new request. R must precede C.

All 60 deals run. On the world tape the old ballot wins before R in 10,
between R and C in 20, after C in 30. These are counts, not odds.
Try `13RC2`, `1R3C2`, `1R2C3`, in that order. The replacement's raw
life agrees in all three. **Every** raw life agrees in the first two:
the return isn't a dispatch and spends no input number.

Across all 60, the replacement has four distinct raw life histories;
the collection of all lives has 24. Give each life its own input
counter and only one collection remains, down to the raw envelopes,
answers and reconstructed portraits. No sends occur inside the
shuffle. The identical due ticks on delayed envelopes say when they
were due, not when they arrived. Even the world tapes match
from step 18.

### Two roads to Three

Now Three stays up. Open the road to Three at 21 or 25 and the road
back at 26. The dead proposer's Accept is ahead of the replacement's
Prepare in the queue. One and Two are enough to carry the old value
in slot 0 and choose the new one in slot 1 at [3,0].

    world lines             [2,0]       [3,0]       Zero's Commits
                            slot 0    slot 0   1     slot 0   1
    three-21.jsonl            153       224  251        276  297
    three-25.jsonl            277       206  224        240  261

In the early film, the voters' **latest durable acceptances** in slot 0
show a majority for [2,0] from line 153 through 214. In the late film,
One moves on at 197 and Three saves at 277. No prefix ever shows that
majority in the latest records. Yet both voted. The certificate for
[2,0] completes **after** Zero has even committed slot 1. The slot-0
value was already chosen at [3,0].

One reports its earlier vote before the replacement chooses what to
send. Three hasn't promised the new ballot yet when it receives the
old Accept. No contradictory votes, no inverted slot order. A Commit
here is a learner's claim, not a client response.

The six lanes in `crossing.json` are identical across these films. So
are all the protocol letters, answers and portraits. This time keeping
the simulator's envelope clocks **does** distinguish the films. See
line 350: Three's reply arrives at 26 either way but was sent at 21 or
25. Those aren't identical raw inputs.

### What a historian can put in order

`src/clocks/lanes.rs` keeps the boundary rows on each node across
restarts, including the local effects and interruptions, with client
admission at the receiving machine. It sets aside scheduler instructions,
world sequence and time. It names inputs, desires and messages by
(node, one-based defining row), keeping every reference. It keeps
envelope timing in `shuffle.json` only. These are projections of these
drop-free films, not a proposed wire format or an assertion that real
crashes leave complete records. No client-side invocation or return
clock is in these lanes.

Take local predecessors and follow arrivals back to matching send
**attempts**. Don't assume the sender logged success before the
receiver saw the message. In both crossing films the smallest closed
cut containing both old votes takes this many rows from nodes 0 to 5:

    35  19  11  21  0  0

That cut stops at each old vote on its own voter. A consistent cut
isn't necessarily a moment the world passed through. On Zero the last
row known to precede at least one old vote is 35 (attempt to Three);
the first with both votes in its past is 128 (arrival of Three's old
Accepted). Arrival isn't dispatch, and ancestry isn't retained knowledge.

Try `open.jsonl`: let Three's replies through at 22 instead of 26.
Zero receives the old Accepted and ignores it: no desires, no state
change (lines 184–186). One's Promise follows. Both old votes now lie
in the past of **every** [3,0] vote in slot 0, instead of just Three's.
Even ignoring a letter leaves an ordering edge **if its receipt is
recorded in that serial history**. We couldn't infer this from a
packet discarded in a separate socket thread without a witnessed join.

In all three sets of lanes each voter saves slot 0 at [3,0] before
slot 1 at [3,0]. Any majority for the latter therefore has a majority
for the former behind it. That's an order we can recover without a
clock in these histories, not a general ordering rule for Paxos slots.

### Close the doors

Would it matter if [2,0] had already won at C? Interrupt two of the
shuffles **right after that customer turn closes**. Stop every voter
still up, let the remaining old Accept hit a closed door, then bring
back only Two and Three. No disk is erased.

* `closed-13RC2.jsonl`: Three reports the old vote. Zero commits old,
  then new.
* `closed-1R2C3.jsonl`: neither reports an old vote. Zero commits new
  in slot 0. One's lone old vote is still on its disk.

These are new continuations, not facts inferred from the uninterrupted
films. Each keeps its original tape prefix through C. Across the two
forks Zero's raw new life agrees right up to Three's Promise. There is
a difference between an operation already protected against this
interruption and one that would have succeeded had we left it alone.

## The receipt in the margin

Run `cargo test --locked --offline clocks::thread -- --nocapture`. Set
`THREAD_OUT` to a fresh directory for the three full tapes.

Did One and Three ever hold the old ballot as their latest acceptance
at the same time? Don't consult the simulator clock yet. In *early*,
put a finger on each old vote. Follow each to the **other** voter's
replacement of that vote. Addresses are node:local row. Walk down a
lane, or cross a wire (→) from send attempt to arrival.

    One saves   1:19 — 1:31 → 0:59 — 0:75 → 3:33 — 3:39   Three replaces
    Three saves 3:21 — 3:22 → 0:56 — 0:71 → 1:33 — 1:39   One replaces

Each voter also saves before its own replacement. So whichever old vote
came second, it came before either replacement. Yes, they overlapped.

The second path passes through a reply Zero ignores at 0:56. In *later*
let it arrive one tick later, after Zero sends the new Accepts. The
votes still overlap. But this time the six lanes cannot prove it. In
*apart*, Three casts its old vote after One replaced its own. These two
films give exactly the same six lanes with local names and no clocks.

Now keep the entire ignored turn, but file it in the margin. Keep the
arrival, dispatch and empty close together; give them no place relative
to the rest of Zero's life. Recompute the local names. **All three**
views agree. Both the answer and the change to Zero's private state
were empty. It was the place of the receipt that carried the proof.

No edited tape is run. All three executions pass strict replay on the
ordinary factory. The margin is deliberately less evidence. Without
a recorded join into Zero's serial order (for example, if a different
thread discarded the reply), don't draw that second path.

## Take a number

Ada asks for a ticket. The desk dies without answering. Bob asks at
the new desk. Ada tries again. Same submissions, same order every time.
Who ought to be holding ticket 1?

Run `cargo test --locked --offline clocks::number -- --nocapture`.
Set NUMBER_OUT to a fresh directory to keep the seven tapes.

One and Two each die just before or just after saving Ada's old offer.
Three never got it. The new desk hears all three Promises. For each row
below, the reports from the three voters are identical in the two films.
The only intervention between columns is holding One's return road a
little longer. The first pair of Promises settles what to carry forward.

    Old votes       One and Two first      Two and Three first
    none            Bob Ada                Bob Ada
    One             Ada Bob Ada            Bob Ada
    One and Two     Ada Bob Ada            Ada Bob Ada

One vote doesn't reserve Ada's place. But it can keep her place if
the new desk hears it in time. Two old votes put her first either way.
These are separate executions. The four learners agree in each.

Read the entries left to right. Ada Bob Ada means the same order occurs
twice in different slots. The log is fine. A little reader, given the
completed prefix, remembers the number it issued per (customer, order).
It gives 1, 2, **1**. With a second independent order from Ada it gives
1, 2, **3**. A set of names would lose an order; a set of slots would
issue an extra ticket. We put the order identity in the request this time.

The reader is a question asked of the tape, not an application or a
response on it. No reply was observed and nobody is claiming a delivery
guarantee. These made-up tickets have just one operation, no expiration,
and no reuse of an identity for different work.

## After Bob

Hold Ada's retry. Let Zero make a contiguous series of Commit claims
through Bob. The same reader could now give Bob a number. **Nobody
on this tape receives one.** Before a single Chosen arrives, crash
everyone still up. Let every announcement hit a closed door. Recover
the three voters and open a different desk, Five, with no prior saves.

    AFTER_OUT=target/after cargo test --locked --offline after_bob -- --nocapture

Use a fresh directory. Compare `1-early-another.jsonl` with
`1-late-another.jsonl`. One voted for Ada's first order at [2,0]
(line 106). Nobody else did. The replacement at Zero hears all
three Promises. Look at **Two and Three**, the empty reports.

    Lines     Both empty reports in    First new offer    First new vote    Bob Commit
    early               211                191 Ada             228             321
    late                191                192 Bob             220             262

Neither Two nor Three voted for [2,0] before promising [3,0].
Neither can do so afterwards. When does Zero have
proof the old ballot can't win? In late, when the second Promise
arrives. In early, it's on the transcript at the third Promise. The
answer to that letter is empty, the private state unchanged. **The
old ballot loses in both films. Its submission supplies the first
ticket in one.** The difference is which pair fixed the new offer.

At Five, all three Promises report the same [3,0] prefix within
each film. Now try three continuations from the same tape through
step 15. Keep Ada's order names A1 and A2 separate from ticket numbers.

    What Ada sends to Five       early (Bob 2)          late (Bob 1)
    quiet     nothing            —                      —
    retry     A1                 A1 B A1     1 2 1      B A1     1 2
    another   A2, then A1        A1 B A2 A1  1 2 3 1    B A2 A1  1 2 3

The dash means **no Commit at Five**, not an empty history. The
campaign has the reports but no waiting customer to start the loop.
In another, A2 has already been committed at Five before Ada retries
A1. Her notebook in these two films links dispatch 728 (early) or
586 (late) back to 88. A2 is independent work, not a promise that
A1 finished. Treating every order below the largest seen as a
duplicate would throw away A1 in late.

If Bob actually heard 2 under this rule, with just these orders in
play at Zero, he could vouch for A1's place even if Ada never heard
anything. Hearing 1 wouldn't reserve her 2. In early, even Five's
complete reconstructed life can't tell whether [2,0] won: replace
the one old vote with two and its inputs, answers and private
portraits still match. In late replace one with none. Five can't
even tell if there was a vote for A1 before Bob's.

## Two desks

Would you know which algorithm was behind the counter if all you got
to see was the order book? Run `cargo test --locked --offline two_desks
-- --nocapture`. Set DESKS_OUT to a fresh directory for twelve tapes.
Read only one learner's fulfilled Commit rows in encounter order. Require
slots starting at zero without skips or repeats. Do that on all three
Raft nodes and all four Multi-Paxos learners. Keep a single ticket reader.

Ada asks, the desk dies, Bob asks, the new desk learns through Bob,
Ada retries the same order. Before reopening, leave zero, one or two
durable copies of Ada's request. In Raft these are term-one appends;
in Paxos they are acceptances on the old ballot. Choose which pair
meets first. The interventions are deliberately **not** identical.

* Raft: let Zero return early and win term two with One's vote, or
  keep it down while One wins with Two. In the latter case Zero
  returns only after Ada retries.
* Multi-Paxos: let Zero hear from One and Two first, or delay One so
  it hears from Two and Three. The acceptors here are numbered 1–3.

    Original copies     First pair       Other pair
    0                   Bob Ada          Bob Ada
    1                   Ada Bob Ada      Bob Ada
    2                   Ada Bob Ada      Ada Bob Ada

The same six answers on both desks. In the middle row, left column,
Raft Zero's lone copy spreads to **all three** before Bob even asks.
Still no Commit: the returning leader doesn't advance by counting
copies of a previous term. This Tick implementation doesn't append a
no-op upon election. Bob's current-term entry carries Ada through.
On the other desk a single report in the first Promise quorum tells
the proposer to offer Ada first. Different obligations, same prefix.

The right column has a different lesson. With two old copies, Zero
needn't come back for Bob to get ticket 2. With only one, Zero's
disk still contains Ada when the other two elect One. It's the wrong
place to look for the order in which to serve customers.

These are six paired schedules, not an equivalence of protocols. No
customer responses are on these tapes. Ada Bob Ada reads as 1 2 1
only because the application remembers the ticket for her order.

## Missing pages

What did we buy by handing the reader a dense, ordered book?
Start the one-copy pair again. Give the reader just **one** learner's
fulfilled Commits as they arrive, even across its restarts.

    PAGES_OUT=target/pages cargo test --locked --offline missing_pages -- --nocapture

Use a fresh directory. In `Ada-Bob-quiet.jsonl`, stop Paxos Three at
221. It misses the first two Chosen notices and the Accept for slot 2.
It comes back at 421. At 443 it commits Ada in slot 2. That's the only
Commit it makes. The post is empty at step 18. There isn't an earlier
page on the way.

**What number for Ada?** Change just the names on the first two orders.
All four quiet films give Three the same two lives: same raw inputs,
local saves, answers, private portraits, even the same endpoint rows
down to world time and sequence. The cabinet at Zero says:

    Slot 0    Slot 1    Slot 2    Ticket for Ada    Is slot 2 a retry?
    Ada       Bob       Ada              1                 yes
    Bob       Ada       Ada              2                 yes
    Bob       Bob       Ada              2                 no
    Bob       Cy        Ada              3                 no

One order per name. The names in slots 0 and 1 also name the film.
A ticket number needn't tell you whether the order was repeated.

### Two ways to fail the old reader

In the matching `fill` films restart **Zero**, not Three, at step 18.
Di asks for a number and the new campaign carries all three old slots.
In `raft.jsonl` restart follower Two after it learns through Bob. Then
let Ada retry and Di ask. Compare the Ada-Bob pair:

    Reader          Commit slots          Length of usable prefix after each
    Paxos Three     2 0 1 3               0 1 3 4
    Raft Two        0 1 | 0 1 2 3         1 2 | 2 2 3 4

Three stays in one life for all four claims. At line 841 it learns
slot 0. If that's Ada, her number is already known, even before slot
1 at 856. If that's Bob, the last three rows in the table still fit
the very same two Commit records. That second comparison is **only**
for a Commit reader: Three as an acceptor also saw the new offers.

The bar is a restart. Raft Two relearns slots 0 and 1 at 634 and 636.
They aren't two new orders. Nor is it enough to filter out relearning:
if the reader itself lost its first book these may be the very pages
it needs. In Paxos, Zero also relearns; Three's gap is a separate issue.

The test keeps an uninterrupted observer, checks equal claims for a
repeated slot, and holds pages beyond a hole. It never uses another
node's book to fill the hole. All seven eventually read Ada Bob Ada Di
as 1 2 1 3 in this pair. That takes two different comparisons: same
slot across lives, same order across slots. It doesn't promise a
repair in quiet, a persistent reader, application or a customer reply.

## The second copy

In the one-copy Raft film, did winning term two with Ada on the
leader's disk secure her place? Did it take all three disks? Ask
what a different term-three leader could still do.

    COPY_OUT=target/copies cargo test --locked --offline second_copy -- --nocapture

Compare `original.jsonl` to the four continuations. They agree
byte for byte through step 21 (line 306). Zero has already won
term two. Both AppendEntries carrying Ada from term one have left.

Stop Zero and Two before delivery. Let One receive its letter, but
stop it either side of saving Ada. No reply escapes. Two's letter
drops. Bring back One and Two. In both films One wins term three.

    Film         Copies after the drop    First Commit at One
    before-bob   Zero                     536 Bob
    after-bob    Zero and One             554 Ada, then 556 Bob

In after-bob the second copy at 317 survives the crash. Two gets
the third at 489. One receives success at 504. Bob asks at 518.
Omit Bob (`after-quiet`) and there is no Commit through step 52,
even with all three disks holding Ada. No client receives a number.

**Why is the second copy enough here?** At the cut after the drop
all three are down, no mail remains, two logs consist of Ada, the
other is empty. A candidate with that empty log cannot get either
holder's vote. Any leader elected from these disks therefore has Ada
and can only extend her prefix. There is no competing entry or older
leader's packet that could first give the empty candidate a better
log. The same argument applies at the first follower Save in the
original (314): the only leader is Zero with Ada, and the remaining
replication packet carries Ada too. This uses the **whole** history.
It is not a rule for advancing Raft's commit index on two copies of
an old term, or a claim that the leader had all this evidence.

In the original all three disks have Ada at 323. Positive replies
reach Zero only at 340 and 343. The first Commit is at 538, after a
current-term entry. The continuation pair shows that the shared
prefix at 306 didn't force Ada first. It doesn't give the scheduler
permission to interrupt the original at any arbitrary row inside
the next step.

## Two copies of an older entry

Run `cargo test --locked --offline --test two_majorities`. These are
ordinary three-node Raft runs on the older Tick clock. The
[test](tests/two_majorities.rs) compares Zero across runs and Two
across runs through the close of Zero's successful term-three
`match_index=0` reply from Two. Each desk sees the same inputs, saves
and answers in both films. Both have x from term one. Neither has
claimed it.

One died just before saving y in term two, or just after. When Zero
dies and One campaigns in term four, Two refuses the empty log but
grants the log ending in term two. In that film y replaces x. Even y
needs a term-four entry before the new leader claims it.

Try again with y on One's disk. This time let Zero replicate a term-three
entry before it dies. Two now refuses One. Two compares One's last
log term (two) with its own (one before the seal, three after).
The term on x is still one.

## The quiet shelf

Does the missing page survive the move from the historical Tick
inhabitants to Recorded Time? Run `cargo test --locked --offline
quiet_shelf -- --nocapture`. Set SHELF_OUT to a new directory for twelve
tapes. These are new scripts using the configurations of P.cold.0000
and R.stale.0000, **not** reproductions or grades of those scenarios.
Each goes through the ordinary timed factory and strict replay.

Two goes down at 24. Ada asks for a ticket, or Bob does. Two comes
back at 32. At 48 Bob asks, using his first order ID in either film.
One sees a complete book. Its ticket reader computes 2 for Bob if
Ada asked first, 1 if Bob is retrying. What can Two say?

    At 60                  Paxos Two by 140     Raft Two by 140
    do nothing             1                    0 1 2
    ask for Cy             1 2                  0 1 2 3
    crash Zero             1 0                  0 1 2 3

These are local Commit slots, not ticket numbers. Raft's page zero is
a no-op, as is its last page after failover. Check the prefix first,
then read only commands. Its first distinguishing letter reaches Two
at 33, an AppendEntries sent before the recovery and delivered after it.

In the first two Paxos pairs, even Two's endpoint rows agree throughout,
including the simulator IDs and timestamps on those rows. It sees Bob
in slot 1. It has no way to answer him from that record. Letting Cy ask
helps Cy get onto the shelf but doesn't supply the missing page.
Crashing Zero instead brings a new campaign. Two sees a distinguishing
Accept at 83 and learns slot 0 at 85. Don't call that Accept a Commit.

A pending offer can be retried. A known choice can be announced.
A learner that missed the announcement needs a different kindness.
These are finite observations. Neither protocol was given an application
checkpoint, a reply path or an explicit repair request. No general
recovery guarantee or progress violation follows from the table.

## The last letter

Don't give the desk a second customer. Keep the quiet shelf's exact
prefix through a fulfilled Send to the absent Two. Bring Two back on
either side of delivery. Let Zero live, or stop it just after sending.

    LETTER_OUT=target/letters cargo test --locked --offline last_letter -- --nocapture

Use a fresh directory. The two letters:

* Paxos: message 23, Chosen, sent at 26 for delivery at 27.
* Raft: message 22, AppendEntries, sent at 32 for delivery at 33.

These are **world steps**, not tape lines. Return at 32 means after
step 32 has completed. A packet is addressed to a node, not reserved
for its sending-time incarnation. In fact Two was down at both sends.

    First Commit of the command at Two       Zero lives    Zero stops
    Paxos   back 26   letter arrives              27           27
            back 27   letter drops                 —           49
    Raft    back 32   letter arrives              33           33
            back 33   letter drops                37           70

Run Ada and Bob separately. The dash means identical endpoint rows
at Two through 140. It got 29 heartbeats, starting at 28. In that
film there **was** a letter already in the mail when Two came back:
a ballot, not the page. With Zero down, One campaigns. Its Accept
at 47 distinguishes the orders; Chosen comes at 49.

Raft's next Wake at 36 repeats the unacknowledged suffix with the
commit point. With Zero down, One's first Append at 68 presumes a
page Two lacks. Two rejects it. The second at 70 backs up, supplies
the command and adds the new term's no-op. See lines 402, 412, 419
in `raft-stop-33-Ada.jsonl`.

Sweep the return while Zero lives. Paxos learns at
27 for returns 24–26 and not through 140 for returns 27–37. Raft
learns at 29 for returns 24–28, at 33 for 29–32, at 37 for 33–36,
and at 41 for 37. In `raft-live-24-Ada.jsonl`, Two saves Ada at 25
but learns at 29 from an **empty** Append. With the later returns
the page itself has to travel, not just the news of its commitment.

### Hold the vote's return letter, not the vote

Paxos, one request, no failover. Return Two at 32
as in the original. Hold only the road from One to Zero. Zero and
One **both vote at 25** in every film. Move One's Accepted across
the retry deadline. Open `reply-31.jsonl` through `reply-35.jsonl`:

    Road opens   Two votes    Whose reply prompts Zero's Commit?   Two learns
        31           —                  One at 31                     —
        32           —                  One at 32                    33
        33          33                  One at 33                    34
        34          33                  One at 34                    35
        35          33                  Two at 34                    35

At 31 the Chosen hits a closed door. At 32 One's reply arrives before
the due Wake can retry. The Chosen goes to the very same closed door,
but it opens in time. At 33 the retry is out. Two can vote even though
its reply won't be counted. Moving the return road doesn't change when
the choice was made. It changes when the proposer hears about it.

In the last pair **even pooling One and Two's complete endpoint rows**
doesn't tell them which reply prompted the announcement. Compare the
dispatch at line 323 of each tape. Zero commits at 330, sends Chosen
to Two at 336, and Two commits at 358 either way.

These are Recorded Time experiments with strict replay, not changes
to either policy, customer replies, or claims about a frozen matrix.

## They needed my vote

In `paxos-stop-27`, One can't win a new quorum without Two. Is that
why Two gets the missing page? Let Zero recover
instead, leaving Two down through a second campaign.

    NEEDED_OUT=target/needed cargo test --locked --offline needed_vote -- --nocapture

Keep one customer. Drop the original Chosen at 27. In each pair
keep the tape identical through the second Chosen's Send.

    Who comes back at 27    New voters     Two back    Commit at Two
    Zero                    Zero and One       40           41
    Zero                    Zero and One       41            —
    Two                     One and Two        48           49
    Two                     One and Two        49            —

* `spare-40` and `spare-41`: Zero and One vote again, this time at
  [2,0]. The Chosen leaves at line 402. Two hasn't cast a single
  vote. It can still learn. Return it at 52 instead and it still
  misses the news.
* `needed-48` and `needed-49`: Two does vote at [1,1] (389). Stop
  it again just after it sends Accepted. That reply reaches One at
  398 and prompts the very Chosen that Two may miss (408). In the
  late film Two comes back with Ada on disk but no Commit through
  step 140. One already learned at 27; don't look for a second
  Commit there to date this new quorum.

The vote was neither necessary nor sufficient for **Two's own
Commit**. What's decisive here is which side of delivery its door
opens on. The dash is a finite observation, not a claim about
every continuation or what an outside historian could infer.

In the Raft control, bounce Zero at 32–33 and keep Two down through
the new election and no-op. Back at 72, Two refuses the first
Append it receives. The refusal reaches Zero at 75. The next
Append supplies the missing suffix and Two commits Ada at 76.

## Where did the pen stop?

Run `cargo test --locked --offline receipt_book -- --nocapture`.
Set BOOK_OUT to a fresh directory to keep the four tapes. Take the two
recorded-time desks separately. For each, give Two the letter it missed
last time. It asks to commit Ada. Stop it just before that effect, or
just after. Deliver the news again in a new life. In Paxos we provoke
another campaign by stopping Zero. In Raft we let Zero try again.

Across each pair, compare **every** machine's inputs and answers, not
just Two's. Keep IDs and time; remove only the global row number from
the compared events. Also check the recoveries, sends, arrivals, save
attempts and results. They match. So do the final books of claims.

    Two                      Before          After
    Paxos 27, Raft 33        abandoned       first claim
    Paxos 53, Raft 37        first claim     relearning

A trace of what the algorithms heard and asked for is insufficient to
tell which side of that first claim we got to. Even recording every
protocol Save doesn't settle it. The world records how far the answer
was drained. That's where the two executions differ.

Could the host just record “interrupted”? Paxos gets through zero or
one of one. In Raft, Two asks for Save, Commit(no-op), Commit(Ada),
Send, Schedule. On line 306 of `raft-before.jsonl`, Two crashes. On
line 306 of `raft-after.jsonl`, the host attempts Commit(Ada) and
fulfills it on line 307. **Both answers were interrupted.** Neither
sends the reply or schedules the wake. The test moves the later cut
back one effect on paper, accounts for the abandoned work and the later
claim's classification, then compares every row apart from its sequence
number.

Now ask a different question: did a ticket dispenser print the number?
Neither tape says. A first claim isn't a print receipt. A relearning
isn't an instruction to suppress printing either. To say which ticket
the customer walked away with, we'd need another witness.
