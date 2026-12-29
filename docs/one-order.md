# One order, one attempt, three endings

Ada asks Zero for a number. Read the middle film first. Can Ada
distinguish it from a crash? Can Zero distinguish it from success?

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
| claim | Zero's command Commit, crash | 299, 300 | 298, 299 |
| held | Zero's command Commit, publication Save, reply Send | 298, 300, 302 | 297, 299, 301 |
| delivered | Same three results at Zero, then arrival, dispatch to Ada, acceptance Save | 311, 312, 316 | 322, 323, 327 |

Ada is node 3, not a voter. At 26 the bench hands the order to
**her**. She writes down attempt 7 and sends it to Zero, already
the ready proposer or leader. No timer, no second try. Only the
order (name and work) goes into consensus.
Raft publishes a no-op first: slot zero, no ticket. Ada gets one
from slot one in Raft and slot zero in Multi-Paxos.

At 29 Zero hears the deciding response from One. Two's reply
is held back so Zero won't get another turn in the same step.
In the last two endings we pause Zero between steps. The reply
can still travel. Only in `held` do we block its road to Ada.
At 30 it is due but still queued, not lost. Within each protocol
even the sequence numbers agree in the two comparisons:
Ada's rows in `claim` and `held`; Zero's in `held` and `delivered`.

## Where to look in the code

* [The exhibit](../src/tickets/exhibit.rs) borrows the timed
  configurations, not the progress scenarios or their claims.
* [The desk](../src/tickets/desk.rs) calls the ordinary protocol.
  It preserves the order of its effects, inserting publication
  after a claim closes a gap and sending only to a waiting customer.
  The host drains this answer in order or stops the desk before
  another turn. Only completed local Saves survive: `protocol`
  records for the protocol, `published` pages for the book. Neither
  the route nor an unpublished claim is a Save.
* [The customer and book](../src/tickets/mod.rs) don't know which
  protocol ran. A reply must match Ada's attempt, order and work.
  Ada can check that; she can't compute the right number herself.
* [The test](../tests/one_order.rs) checks these six endings and
  replays all participants. Strict replay checks reproducibility,
  not whether a consistently wrong desk told Ada the truth.

These are composite tapes. The protocol-only accounts don't attest
to them. This opening stops here: no restart, lookup, changed work,
retry or independent check of the ticket computation is demonstrated.
