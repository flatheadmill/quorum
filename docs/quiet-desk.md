# The quiet desk

Ada has ticket two. She asks another desk about it. The desk
doesn't know. All three desks are running and the leader talks
to the other two every four ticks. What would make it learn?

    cargo test --locked --offline --test quiet_cycle -- --nocapture

In [the experiment](../tests/quiet_cycle.rs) Two has published the
first ticket. Stop Two at 38, issue Ada's second ticket and restart
Two at 42. There isn't a single letter left on the road.

## Could the book really end at one?

Compare a run in which Ada asks for her first ticket three more
times instead. Each retry costs three inputs: a customer prompt,
a submission and a reply. Issuing a second ticket under Multi-Paxos
while Two is down costs nine: prompt, submission, two Accepts, two
Accepted replies, two Chosens and a ticket. Letters dropped at the
closed desk don't spend input numbers.

Through 94 every input to Two matches, even the serial numbers.
Zero wakes at 43 and sends its ballot to both peers. At 44 One
sets an election deadline of 64 and Two sets 75. Zero sends again
at 47. The new pulse reaches both long before either deadline.
No proposal needs a retry. Nobody sends the old decision again.

The test checks thirteen repetitions. The reason this can go on
is the state left at the end of each repetition: empty roads, the
same ballot, the same relative deadlines, nothing left to do but
send the next pulse. No general claim about other schedules or
other implementations of Paxos follows.

## What if the leader dies?

Go back to the longer book. Ada accepted ticket two at 42. At 94
she asks Two through a forwarding office. At 98 she hears Unknown.
That tells her Two was behind when it answered, not that it is
behind now. Compare [an older Unknown](come-back.md#what-does-silence-tell-ada)
that was already on the road when Ada got her ticket.

Leave Zero alone and Two still has one page at 150. Stop Zero at
102 and One campaigns. At 125 Two publishes the second ticket.
Ada's notebook is identical in these two runs. We want the page
without having to lose the leader.

## What does Raft send?

Same interruption. For the shorter book a single lookup through
the office at a live desk balances the input count. Two starts
again at 42. Its first message in either run is input 56 at 45.

| Book | Entries in AppendEntries | Commit claims on that turn | New pages |
| --- | ---: | ---: | ---: |
| One ticket | 0 | 2 | 0 |
| Two tickets | 1 | 3 | 1 |

Raft's opening no-op occupies a position. Even the empty message
reports the leader's commit index, so Two can claim positions it
already has on disk. In the longer book the message also carries
the missing work. The desk saves just the new page. Count claims
and you would think the empty message repaired two pages.

## What did the leader have to teach?

Freeze the tape immediately after Two restarts at 42, before the
next message. We know what book we meant to create. Check that
the leader actually heard enough to establish it. The page we're
missing shouldn't be the evidence that we're missing a page.

In Multi-Paxos the [desk reader](../src/timed_paxos_account/desks.rs)
follows one campaign from reservation through the first quorum of
promises. For each position it needs matching votes from two different
desks, backed by their saved records and heard by this leader in this
life. A second copy of one vote won't do. Take full entries from
position zero up to the first gap. The reader checks the work put
to a vote, not which customer letter made the desk propose it.

For Raft this particular opening needs only the first term. Zero
and One vote for Zero. Check their actual logs when One sends a
successful reply. Credit Zero with that match when it receives the
reply. In the longer run, stop just before that dispatch: both logs
already contain the new entry. Advance one row. Neither disk has
changed, but Zero now has the evidence. It hasn't published yet.

Compare this frozen book with the [checked pages](../tests/support/pages.rs)
at each desk. Keep every position, including the opening no-op
in Raft. A replacement leader must earn its own authority; the
obligation to finish the original book doesn't go away with Zero.
