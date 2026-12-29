# Competing offers

Ada offers two different jobs under A1. Can a desk refuse one of
them before it has a place in the book? After Ada has heard the
refusal, can that same job still turn up in the book?

```sh
cargo test --locked --offline --test competing_offers
cargo test --locked --offline --lib tickets
cargo build --locked --offline
q=target/debug/quorum
for name in $("$q" scenarios | grep '^competing-offers-'); do
    "$q" "$name" > "target/$name.jsonl"
    "$q" replay "target/$name.jsonl"
done
```

An offer names the work and the desk. A [retry](another-desk.md)
must repeat work already offered. Both send a Submit. The attempt
and return path stay out of consensus.

## Together: two slots

In `competing-offers-{paxos,raft}-together`, Zero hears regular
on attempt 7 and rush on 8 at step 27. It proposes both. Read these
one-based JSONL lines in order, especially the two Sends:

| Act | Multi-Paxos | Raft |
| --- | --- | --- |
| Zero hears both offers | 230, 242 | 250, 262 |
| Zero claims regular and saves ticket one | 346, 348 | 336, 338 |
| Zero sends the refusal on 8, then the ticket on 7 | 350, 352 | 340, 342 |
| Zero claims rush and saves the losing page | 374, 376 | 352, 354 |
| Ada records the refusal and then accepts one | 392, 398 | 382, 388 |
| Two, which never heard Ada, saves the losing page | 440 | 446 |
| Zero publishes rush **A2** and Ada accepts two | 559, 588 | 552, 564 |

Both Sends belong to the turn that published **regular**. That
page binds the name. The [desk](../src/tickets/desk.rs) can now
answer every waiter for A1. It sends refusals first, so we can
stop with a refusal but no ticket. The refusal repeats the offered
name and work under `conflict`. It doesn't say which work won or
give a number. It's not a claim that the work itself is unacceptable.
At 36 Ada offers rush under A2. It gets the next number.

The [book](../src/tickets/mod.rs) must still advance over the
losing slot. The page records the slot and refused order, no
attempt, ticket or return path. It's not a no-op. On reconstruction
the earlier pages must already bind that name to **different** work.

## Apart: how long does a refused offer live?

In `competing-offers-{paxos,raft}-apart`, rush reaches One on 7
at 26, a step **before** regular reaches Zero on 8. But Zero is
leading. Regular is still first in the book. Ada accepts ticket one
at 30. One learns regular and answers its rush waiter. There isn't
even a rush A1 page yet.

| Act | Multi-Paxos | Raft |
| --- | --- | --- |
| One hears rush, then Zero hears regular | 220, 233 | 240, 253 |
| Ada accepts regular on 8 | 329 | 340 |
| One publishes regular and refuses rush | 342, 344 | 372, 374 |
| Ada records the refusal on 7 | 360 | 400 |
| Ada accepts ticket two for rush A2 | 507 | 513 |
| Zero dies at 46 | 570 | 602 |
| One publishes its next page without another customer | 792 | 729 |
| Ada accepts ticket three for A3 from One | 1007 | 841 |

The desk's waiter and the protocol's queue are different things.

* [Multi-Paxos](../src/paxos_time/policy.rs) queued the work at
  idle One. The desk answered Ada at 30, but the protocol still had
  the work. One campaigns at 64 and proposes rush A1 for slot 2
  at 66 (675–679). It publishes the losing page at 68.
* [Raft](../src/raft_time/policy.rs) ignored a client submission
  at a follower. One's new term brings a no-op in slot 3. No rush
  A1 page appears.

Neither desk sends a second refusal. Only at 86 does Ada submit
A3 to One. She gets three at 90 in both films.

## Check the cuts

* `reopen_between_the_two_answers` opens Ada on the Together Saves
  through the refusal. There is no ticket and 7 is still waiting.
  Give her the actual next dispatch in the same batch.
* `work_has_no_priority` reruns all four scripts with the two work
  labels exchanged. The exchange accounts for every differing byte.
* The [integration test](../tests/competing_offers.rs) checks the
  pages on all three desks before A2, then on the surviving desks
  before A3. It also tries to open inconsistent losing pages.

What if the next order comes from Bob, and his notebook also
starts at attempt 7? See [Two notebooks](two-notebooks.md).
