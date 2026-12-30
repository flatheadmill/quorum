# Can yesterday's question still get a yes?

Zero sends a question to One. Hold it. Call it A.

Restart Zero. Let it ask again. Call that question B. Give B to
One first. One prepares its answer, but we refuse the handoff.
Nobody has heard the answer.

Restart One. Give the new One the old letter, A.

What should One say? Would it say anything different if we had
kept B in our pocket?

## What a yes costs

In Multi-Paxos the question is a Prepare. Zero reserved ballot
[1,0] before trying to send A. That's why the replacement can
ask for [2,0] instead. One's promise for [2,0] rules out [1,0].
It doesn't matter that nobody heard the promise. The next One
has to keep it.

Try repeating B instead. A desk that remembered its promise
and a desk that forgot everything could both say yes. To find
out what the desk remembers, ask it a question that would have
been safe to answer differently yesterday.

In this Raft the question is a pre-vote. Both Zeroes are asking
about a possible election for term 1. The polls have different
names, but a yes to either of them spends no vote. The next One
grants A on both roads. Compare `raft-held` and `raft-interrupted`.

## Which answer would you keep?

This time let One's answer to B out. Keep it in your pocket
across One's restart. Give Zero the replies in this order:

1. The replacement's brand-new yes to A.
2. The previous desk's old yes to B.

Zero still has poll B open. Which reply can start an election?

The second. In `raft-sting/0`, line 29 brings the replacement's
grant. Line 30 closes the answer with a count of zero. It wasn't
a long pause. Zero finished that turn and had nothing to do.

Line 31 brings the grant from One's previous life. It's for the
right poll. Zero enters term 1, votes for itself and asks for
votes. The first request leaves at line 42.

## How far does the yes have to travel?

Go back to the moment One answers B. Let the grant reach Zero
before replacing One. Now Zero sends a real vote request.
Hold that request on one road and deliver it on the other.
Don't return the vote.

Zero's files agree. Yet on one road the replacement still grants
A, and on the other it says no. Follow the letter *back* to One
in `raft-vote-delivered/1`. One receives the request at line 12,
records term 1 and votes for Zero. After the restart A is still
asking about a possible term 1. That's no longer a higher term.
Even though the candidate is the very desk One voted for, the
answer to this pre-vote is no.

## Can we throw away an answer to an obsolete question?

Let the replacement at One run its own poll while the old yes
to B is in transit. Zero grants One's poll. One can now enter
term 1 and answer A with a no. Keep both of One's letters:
the old yes to B and the new no to A. Give Zero a choice of
which to open first.

* **Yes first.** Zero starts an election too. Both candidates
  vote for themselves. When each gets the other's vote request,
  each refuses. Two candidates, not two leaders.
* **No first.** The answer is to the wrong poll, but it brings
  news of term 1. Zero adopts that term and abandons its poll.
  The yes to B now does nothing. When One asks for a real vote,
  Zero grants it.

We don't deliver the resulting votes. The point is the order
in which Zero learns two things, not who wins.

## Read the files

    KEEP_YESTERDAY=1 cargo test --locked --offline --test yesterday -- --nocapture | sed -n '/^Journals: /p'

At the printed directory compare `paxos-held/1` with
`paxos-promised/1`. For the two candidates try:

    for road in raft-rival-held raft-rival-first; do
        echo "$road"
        jq -c 'select(.what=="dispatch" and .why=="message") |
          [.seq+1, .origin.incarnation, .message.type, .message.term,
           .message.round.candidate, .message.round.token, .message.granted]' "$road/0"
    done

Look out for token 3. Both candidates used it. The token alone
doesn't name a poll. And the envelope's incarnation belongs to
the sender of the letter, not necessarily the candidate.

The line numbers are local, starting at one. In `raft-rival-held`
One restarts at line 12. We can prove that happened before Zero
heard the old grant at line 34. The new One sent its own poll
at line 22 and Zero heard it at line 29. In fact Zero's journal
alone shows a letter from incarnation 1 followed by a grant
from incarnation 0. Raft itself doesn't see those envelopes.

Now put a finger on One's line 28, where it hears Zero's grant.
Which desk heard its grant first?

    cmp raft-rival-held/0 raft-rival-twin/0
    cmp raft-rival-held/1 raft-rival-twin/1

Neither file changes. In the first run One had already voted for
itself and refused A when Zero heard the grant for B. In the twin
Zero heard that same grant before One even heard Zero's grant.
One hadn't saved a thing yet.

The [road](../tests/yesterday.rs) knows which it ran.
The [reader](../tests/yesterday/read.rs) has only the files.
It follows local order and matches each received envelope to
an attempt in the other file. Neither grant receipt leads to
the other. **By the time Zero opened the grant, it had already
opened a letter from the life that replaced the grant's writer.**
We can't tell whether the replacement had heard its own grant yet.

Try the same question in `raft-rival-first`. Now One heard its
grant at 28, sent the denial at 48, and Zero heard the denial
at 34 before hearing its grant at 42. That one letter puts the
two receipts in order.

Compare files from the same run. The fixture reuses run names
on alternate roads. We assume intact journals, one writer per
desk and a courier that keeps each envelope intact. A new Start
shows replacement, not how the previous life ended.

These are two live desks in a three-member configuration. We
hold the mail for the third member and any self-mail. Each desk
has its own journal and local clock. The road advances a clock
to a deadline the desk actually requested, moves whole frames
between turns, and starts replacements on the same storage.
No socket, global clock or recorded list of inputs is involved.
