# Another desk

Ada hasn't heard from Zero. She takes the same order to One.
One has just restarted and can't reach either peer. Can it give
her a number **before** Zero's old letter gets through?

```sh
cargo test --locked --offline --test another_desk
cargo test --locked --offline --lib tickets
cargo build --locked --offline
q=target/debug/quorum
for name in $("$q" scenarios | grep '^another-desk-'); do
    "$q" "$name" > "target/$name.jsonl"
    "$q" replay "target/$name.jsonl"
done
```

Start from the [held answer](one-order.md). Zero sends its reply
to attempt 7 at 29, dies at 30 and restarts at 31. Leave the
reply on the road until 90. There is no forwarding office here.

At 30 One has already published A1 under Multi-Paxos. Under Raft
One has the command in its log but has only published a no-op.
Let Zero campaign again. At 56 its AppendEntries tells One how
far the book has committed. One publishes A1, then another no-op.
Only **now** do we restart One in both runs. Keep it isolated
from the other desks through the end.

## Who answered?

Read these one-based JSONL lines. The left column is
`another-desk-paxos-retry`, the right `another-desk-raft-retry`.

| Act | Multi-Paxos | Raft |
| --- | --- | --- |
| One claims A1 and saves its page | 318, 320 | 531, 533 |
| One dies, then reopens from its own Saves | 599, 604 | 563, 568 |
| Ada saves the new attempt and sends A1 to One | 616, 618 | 580, 582 |
| One hears attempt 8 and sends ticket one at 57 | 621, 625 | 588, 592 |
| Ada accepts at 58, then sends A2 to Zero | 632, 653 | 599, 609 |
| Ada hears 7 at 90 and records a duplicate | 858, 862 | 838, 842 |
| A2 reaches Zero at 94, Zero publishes at 96 | 896, 959 | 871, 916 |
| Ada accepts ticket two on 9 at 97 | 974 | 934 |

The prompt `{"retry":{"customer":"Ada","order":1},"at":1}`
asks Ada to copy the work from her notebook. Compare the resulting
**Submit** with the first one: different attempt, identical name
and work. The new destination stays with attempt 8. It doesn't
redirect the reply to 7 or change where Ada sends A2.

One's second life has had just two inputs when Ada accepts:
Start and the submission. The answer to the latter is one Send.
No new page, no proposal, no change to the timer. A2, by contrast,
needs agreement. Zero and Two can do that without One. Isolation
doesn't stop One's own timer: it wakes at 76 under Multi-Paxos,
86 under Raft. The films stop at 100, a step before One rejoins.

Don't judge this run by the two numbers at the end. Before the
[desk](../src/tickets/desk.rs) checked its book on submission,
One answered this same request with **zero effects**. The script
still prompted A2 at 58. Ada eventually got both numbers, learning
the first one from 7 at 90. The [test](../tests/another_desk.rs)
asks what she knew at 58 and what was still on the road at 90.

## Same name, different work

`known_name_is_not_enough` opens One on the actual recovery prefix
and tries rush A1, then regular A1. The first answer echoes the
refused offer under `conflict` with its attempt, **no ticket**.
The second still gives one. Isolation alone could hide a stray
proposal, so the test fails on any call into the protocol and
checks for a leftover waiter after each request.

That's a desk probe, not a change of work on Ada's pad. It needs
a published binding. This isn't secrecy: a lookup by name still
returns the published ticket, including the work.

Now open One on its earlier Saves, just through 28. There is an
acceptance (line 260) or a log entry (261), but no ticket page.
In `a_vote_is_not_a_binding` a [lookup](come-back.md) gets Unknown
and leaves no waiter. A submission, regular or rush, leaves a
waiter but gets neither a ticket nor a refusal on that turn.
The probe stops there. It doesn't predict progress. Now give Ada
[two competing offers](competing-offers.md) before any desk knows
which one wins.
