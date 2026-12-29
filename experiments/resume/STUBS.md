# Who supplied the value?

Start at Five's desk. It offers the old value in slot 0 at [3,5].
Which of the two equal submissions supplied that value? Not which
person made it, whether one was a retry, or whether anyone was served.
No such identity, response or application event appears on these tapes.

```sh
STUBS_OUT=target/stubs cargo test --locked --offline two_stubs -- --nocapture
```

Use a fresh directory. Each film has a world tape (`.jsonl`) and the
independent account (`.json`). All six pass strict replay. Line numbers
are one-based; input numbers start at zero and belong to a single run.

## The stub disappears before the first Send

In the [messenger quartet](NO-OVERLAP.md), Five always adopts from
[3,0]. In `repeat`, that earlier desk at Zero took the value from its
queue (submission 24). In `adopt`, `other` and `both`, Zero adopted it
from [2,0], whose proposer took it from submission 18.

Reconstruct Zero just **before answering input 37**. In `repeat` its
queue is [old, new], elsewhere just [new]. Answering that Promise
produces the same six desires and the same private state, before the
bench drains a single effect. The rest of that life's inputs, answers
and portraits agree. So does Five's whole second life. This isn't
forgetting at Commit or at a crash. It's the difference between
removing an adoption and popping the queue in `propose_waiting`.

## Suppose we kept every pop/adopt decision

Two more films. In *both*, the offers for slot 0 are:

    [2,0] fresh       [3,0] adopted       [3,5] adopted

Both submissions actually reach Zero. Each is the same typed client
input, at the same time with the same raw input number, as in the
other film. What differs is which lifetime answers it.

                 input 0         input 10        [2,0] allocated on
    first        life 1          life 2          input 9 (Promise)
    second       life 0          life 1          input 10 (Client)

Lives 0 and 2 never activate. Life 1 sends three Accepts and dies.
In `first`, input 0 waited until the second Promise. In `second`, the
campaign was already ready when input 10 arrived. Compare the fresh
allocation's close at lines 84 and 87. Its immediate parent needn't
be the client it consumes.

The fresh desk ends the allocating turn with the same answer and
private state. The save streams, choices, proposal IDs, fresh/adopted
labels and client counts all agree. **Even the complete acceptance
ancestry of each adoption agrees.** From line 96 through the end the
encoded world tapes match, without taking out so much as a row number.
Zero's next active life and Five have no experiment to perform on
their own histories that will settle the question.

## What to keep

Read the two tapes backwards. In each, Five commits at 554. For
the slot-0 proposal behind its [3,5] choice:

    Five's allocation 437 → [3,0] Saves 223,232 → Zero's allocation 200
                         → [2,0] Saves 105,114 → Zero's allocation 84 or 87
                         → client dispatch 13 (first) or 83 (second)

At an adoption, the account identifies the selected earlier ballot
in the frozen Promise quorum. Its cited acceptances are individual
fulfilled Saves; don't require a prior majority. Follow each Save's
parent input through the received envelope to the originating Send
and its closed allocation. Two matching reports can point back to
one offer. They aren't two customer orders.

At a fresh allocation, we need the **particular queue removal**,
not just a count for this value. For these slot-zero films the first
client dispatched in the allocating lifetime suffices, including
the turn itself. Elsewhere one would need to account for earlier
consumption. A closed adoption doesn't consume a client. A crash
doesn't hand its queue to the next life.

The test in `src/clocks/stubs.rs` follows these links for this closed
family. It doesn't change what a proposer stores or what the account
certifies. A preserved link to the source occurrence could spare a
desk the backwards walk. To audit that link we still need the evidence.
And to call it *my order*, the customer must be able to match that
occurrence to an intention. Equal values supply neither half.
