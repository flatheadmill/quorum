# The quiet desk

Ada has ticket two. She asks another desk about it. The desk
doesn't know. All three desks are running and the leader talks
to the other two every four ticks. What would make it learn?

    cargo test --locked --offline --test quiet_cycle --test quiet_progress -- --nocapture

In [the experiment](../tests/quiet_cycle.rs) Two has published the
first ticket. Stop Two at 38, issue Ada's second ticket and restart
Two at 42. There isn't a single letter left on the road.

## One question

At 44 Two hears Zero's ballot and a length. Two has one page. If
Zero says one, Two does nothing. If Zero says two, Two asks for
slot 1. Zero sends the same Chosen it would have sent when the
decision was made. At 46 Two can publish ticket two. There are
thirteen heartbeat rounds before Ada asks and only one question.

The length is a hint. It cannot turn Two's old vote into a
decision. Nor can it set the finish line for the experiment.
In [the short advertisement](../tests/quiet_progress.rs) the
leader has heard enough to teach five positions but keeps saying
zero to Two. Every answer checks out. Two has no pages.

## Can I use my old vote?

Sit at Two. At 28 you voted for regular. At 61 you restart with
that vote still on disk. One tells you the book has one page.
Can you fill it in? Watch only the letters across your own counter.

```sh
for work in regular rush; do
    cargo run -q --locked -- old-vote-paxos-$work | jq -c '
        select(.when >= 61 and .when <= 67) |
        select((.what == "dispatch" and .why == "message" and .to == 2)
            or (.what == "result" and .why == "send" and .node == 2)) |
        [.when, .message]'
done
```

Zero fell over before saving its own vote. One was down. Your vote
was the only one. While you were away One and Zero could choose
either job. In one run Ada retries regular; in the other she offers
rush under the same name.

At 65 the same heartbeat draws the same question. At 67 the answers
differ. [Compare every input to Two](../tests/quiet_progress.rs)
before that tick, all the way back to startup. They're identical.
Had you copied your vote onto the page, the first film would have
made a fine demonstration of a broken rule.

## What does a question cost?

Let Two miss the second decision and hear the next four before
the answer arrives. Saving that answer can publish five pages.
Crash it between any two effects of that turn. Only completed
pages survive. A claim without its page saves no questions.

In this run the leader sends a heartbeat every four ticks. Allow
four ticks until the next send, one for delivery and two for the
question and answer. Each further missing position costs at most
four more ticks. That's 23 ticks for five positions on these
one-tick roads. With a longer round trip the next pulse can
provoke another question before the first answer arrives.

The test prints the serialized JSON payload costs after restart.
Five questions and five answers cost 710 bytes. With one more page
saved before the crash they cost 568. The eighteen heartbeats
cost 900 either way, including 270 bytes for the new length field.
These are single-digit examples, not wire sizes for a real network.

## Could the book really end at one?

Compare a run in which Ada asks for her first ticket three more
times instead. Each retry costs three inputs: a customer prompt,
a submission and a reply. Issuing a second ticket under Multi-Paxos
while Two is down costs nine: prompt, submission, two Accepts, two
Accepted replies, two Chosens and a ticket. Letters dropped at the
closed desk don't spend input numbers.

In [the original experiment](https://github.com/flatheadmill/quorum/blob/22b5747/tests/quiet_cycle.rs) the heartbeat carried no length.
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

Stay with that original implementation and the longer book. Ada accepted ticket two at 42. At 94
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

[Can Two say no?](can-two-say-no.md) Give the desk a complete book,
then let Ada ask about a letter still on the road.
