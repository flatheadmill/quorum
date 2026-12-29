# One order, one attempt, three endings

Ada asks Zero for a number. Read the middle film first. By step 30
can Ada distinguish it from a crash? Can Zero tell whether she heard?

Build once for capture and strict replay. From the repository root:

```sh
cargo test --locked --offline --test one_order
cargo build --locked --offline
q=target/debug/quorum
for name in $("$q" scenarios | grep '^one-order-'); do
    "$q" "$name" > "target/$name.jsonl"
    "$q" replay "target/$name.jsonl"
done
```

Here are one-based lines for `one-order-paxos-*` and `one-order-raft-*`.
Read **results**, not desires. In the first ending even the reply is
already in Zero's intentions.

| Ending | What to look for | Multi-Paxos | Raft |
| --- | --- | --- | --- |
| claim | Zero's command Commit, crash before saving the page | 299, 300 | 298, 299 |
| held | Zero's command Commit, publication Save, reply Send | 298, 300, 302 | 297, 299, 301 |
| delivered | Same three results at Zero, then arrival, dispatch to Ada, acceptance Save | 311, 312, 316 | 322, 323, 327 |

Ada is node 3, not a voter. At 26 the bench hands the order to
**her**. She writes down attempt 7 and sends it to Zero, already
the ready proposer or leader. No timer, no second try. Only the
order (name and work) goes into consensus. Raft publishes a
no-op first: slot zero, no ticket. Ada gets one
from slot one in Raft and slot zero in Multi-Paxos.

## What the crash interrupts

Read `one-order-paxos-claim`. All three desks saved their votes
at 28 (lines 251, 260, 269). The order is settled. At 29 Zero
claims it. The crash abandons the page and reply (desires 55 and
56) **and** the three Chosen announcements. Neither surviving desk
has claimed the order by the end of the film.

Commit adds to the bench's account, not to Zero's Saves. Stop
one effect earlier and Zero has the same durable records. Stop
one effect later and Zero has the page but there is no reply in
flight. Neither of those cuts is the `held` ending.

## What the pause buys

At 29 Zero hears the deciding response from One. Two's reply
is held back so Zero won't get another turn in the same step.
In the last two endings we pause Zero between steps. The reply
can still travel. Only in `held` do we block its road to Ada.
At 30 it is due but still queued, not lost.

Within each protocol, even the sequence numbers agree for Ada's
rows in `claim` and `held`, and for Zero's in `held` and `delivered`.
That second comparison ends with the pause. Ada's dispatch consumes
a global input ID that could change the next input Zero sees.
And publication here is local: at 30 in `held`, One and Two have
also published A1 in Multi-Paxos (320, 329), but not yet in Raft.

## Where to look in the code

* [The exhibit](../src/tickets/exhibit.rs) borrows the timed
  configurations, not the progress scenarios or their claims.
* [The desk](../src/tickets/desk.rs) calls the ordinary protocol.
  It preserves the order of its effects, inserting publication
  after a claim extends the contiguous prefix. This first path
  answers a waiting request when the page is new.
  The host drains this answer in order or stops the desk before
  another turn. Only completed local Saves survive: `protocol`
  records for the protocol, `published` pages for the book. Neither
  the route nor an unpublished claim is a Save.
* [The customer](../src/tickets/customer.rs) and
  [book](../src/tickets/mod.rs) don't know which
  protocol ran. Ada asserts that the reply matches her one attempt,
  order and work. A mismatch would fail the run, not record a
  refusal. She can't compute the right number herself.
* [The test](../tests/one_order.rs) checks these six endings and
  replays all participants. Strict replay checks reproducibility,
  not whether a consistently wrong desk told Ada the truth.

These are composite tapes. The protocol-only accounts don't attest
to them. This opening stops here: no restart, lookup, changed work,
or retry is demonstrated.

## A desk that gives the right answer too soon

Run `cargo test --locked --offline --test ticket_witness -- --nocapture`.
The [test](../tests/ticket_witness.rs) checks the six films and then
changes what the participants do, not what the tape says they did.
A test double lets the desk send ticket one before saving the page.
By the time Ada hears, the page is there. Look only at the final book
and the mistake disappears.

The other controls send before saving the attempt, omit the claim,
send a plausible but wrong number, or let the customer record
acceptance without hearing a reply. Strict
replay with the same faulty participants reproduces all five mistakes.
Replay with the ordinary participants detects a divergence. A separate
reader asks a different question: did the earlier rows justify this act?
It checks the desk's own claims at publication, publication at send,
and the dispatch behind Ada's decision. It knows the one order in this
exhibit and its correct number. It neither proves consensus nor checks
arbitrary ticket histories.

Within each protocol, Zero's final Save stream is identical across
these controls and the ordinary run. The ordinary constructor opens
every one. Recovering a book cannot tell us whether a reply left too
early, or even whether the desk claimed the entry it published.

Now [come back without help](come-back.md). Which of the first two
endings leaves Zero able to tell Ada her number after a restart?
