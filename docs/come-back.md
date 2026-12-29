# Come back without help

Continue [the opening](one-order.md) at 30, while Ada is still
waiting. Zero restarts out of touch with its peers. Does it know
Ada's number? Can she ask without getting another one?

```sh
cargo test --locked --offline --test come_back --test one_order --test ticket_witness
cargo build --locked --offline
q=target/debug/quorum
for name in $("$q" scenarios | grep '^come-back-'); do
    "$q" "$name" > "target/$name.jsonl"
    "$q" replay "target/$name.jsonl"
done
```

Read the `recover` row. It names the count and hash of the completed
local Saves given to Zero's constructor. Within each protocol the
two inputs differ by **one page**. In both, Zero saved the order
in its log or its acceptance. Only in `held` did it also save the
ticket. In Raft there's a page for the opening no-op either way.

| Film | Zero recovers (Saves) | Zero sends | Ada records | What she learns |
| --- | --- | --- | --- | --- |
| come-back-paxos-held | 338 (4) | 369 | 383 | Ticket 1 |
| come-back-paxos-claim | 307 (3) | 338 | 352 | Unknown |
| come-back-raft-held | 330 (6) | 361 | 375 | Ticket 1 |
| come-back-raft-claim | 325 (5) | 356 | 370 | Unknown |

Those are one-based lines. The difference is visible at the same
time in all four films: Zero answers at 33, Ada hears at 35.
Between construction and the answer Zero processes just Start
and the lookup. The events and local times agree; the host input
numbers differ. Nothing tells the new desk about its former claim.
Unknown here means **no published number here**, not “no trace
of A1.”

## Two letters to keep out of the way

If Zero's old reply can get through, how do we know Ada heard
from the replacement? A partition blocks a whole road, so it
would hold a fresh reply on that road as well. Ada writes down
a new attempt, 8, and uses a second route in both directions:
3 → 4 → 0 → 4 → 3. Four is a forwarding office with no storage,
no vote and no knowledge of tickets. Ada keeps her own notebook.
She hears from Four, not directly from Zero. In `held` the reply
to 7 is still queued on 0 → 3 at the end. Run
`cargo test --locked --offline --lib when_the_road_reopens` to
let it through at 90. Ada records a duplicate, not a second
acceptance. A different number would be an error.

And a letter can come from Zero itself. Read line 337 in
`come-back-paxos-held`. Zero sent Chosen to itself before it died.
Isolating it from its peers wouldn't keep that news out. Leave
Zero down for the delivery at 31. The letter drops. Only then
open the desk.

The new [lookup](../src/tickets/desk.rs) reads the published book.
It neither calls the protocol nor registers a waiter. Unknown
closes this lookup, not the original order. A constructor rejecting
damaged storage is a failure to open, not Unknown. A constructor
that silently lost a saved ticket would open but give the wrong
answer in the held film.

## What changes the answer?

Continue `claim` only. At 38 Two's old responses reach Zero.
Each dispatch closes with zero effects (Multi-Paxos line 358,
Raft 376 and 379). The repair does need peers. Zero has already
set its timer at Start, before Ada asks (312 or 330); the lookup
doesn't touch it. No customer resubmits.

* Multi-Paxos starts a campaign at 40. It adopts A1, reclaims
  slot zero and publishes the ticket for the first time at 44
  (lines 505 and 507).
* Raft starts a pre-vote at 47. Its new term's no-op carries the
  earlier entries to commitment at 53. Zero relearns the old no-op
  without publishing it twice, relearns A1, publishes the ticket
  and advances over the new no-op (lines 526–534).

The `relearning` label belongs to the bench. The previous life
claimed the entry; the desk has to learn it afresh.

The script prompts Ada to ask again at 54, after both repairs.
At 58 she accepts ticket 1 on
attempt 9 (line 653 in Multi-Paxos, 634 in Raft). The published
page preceded the question. The question didn't repair the book.

## The wrong desk can open for business

    cargo test --locked --offline --test come_back a_readable -- --nocapture

Keep both tapes intact. In a test factory, open Zero on the other
film's records when replay requests recovery. The two lists match
exactly except for one last page. Both are valid, so construction
succeeds. Even the Start answer agrees. The first divergence comes
at the close of the lookup, before the reply can leave:

| Borrowed or omitted page | Multi-Paxos | Raft |
| --- | --- | --- |
| Add the page to claim | 336 | 354 |
| Take the page from held | 367 | 359 |

The constructor is entitled to neither substitution. This tests how
we'd notice one, not a failure of ordinary recovery. A separate reader
checks Zero's own history at each lookup reply. It keeps completed
pages across the crash but throws away unpublished claims and the
old return path. Recovering from a bad record, lacking a local answer
and quietly opening the wrong book are three different problems.

Now give Ada [two unfinished orders](two-orders.md). Which question
did the old letter answer?

## What does silence tell Ada?

Try `cargo test --test lost_letter -- --nocapture`. At 29 Zero
sends the ticket. Kill both Zero and Ada. If the road stays open,
the letter reaches a dead customer at 30 and drops. Close the road
instead and the letter survives them both.

Restart both at 31. Ada tries One and gets her ticket. Stop at 89.
Every saved record at every participant agrees between the two
runs, as does every input Ada has seen. The bench can point to the
original letter still in one queue. Ada cannot. At 90 she finally
hears from Zero in that run and files the answer as a duplicate.

Now try `cargo test --test late_unknown`. Ada asks about a second
order that's still on the road. At 34 the desk truthfully answers
that it doesn't know. Watch the order in which Ada learns things:

| Time | Ada's notebook |
| --- | --- |
| 94 | Accepted ticket two for the second order. |
| 101 | Asked One for it again on attempt 12. |
| 102 | Heard “unknown” on lookup 10. |
| 103 | Heard ticket two on attempt 12. Duplicate. |

The negative answer belongs to the lookup. It neither takes back
the ticket nor answers the retry. Change just the name on lookup
10 to the first order. Through 103 every desk result except sends
to the customers or their forwarding office stays the same. That's
a comparison between two questions, not between asking and silence.
