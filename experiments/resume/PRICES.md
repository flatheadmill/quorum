# Three prices for remembering

Ada walks up to a ticket desk with a copy of an old order. “Please
don't do it twice.” Then “Did it go through?” Then “What number did
I get?” What would you have to keep to answer each question?

An order has a name: customer and order ID. A1 means Ada's order
one, not ticket one. A fresh order takes the next number. While we
still owe the answer, a retry gets the original number. Orders can
arrive out of sequence.

These are reader experiments. The algorithms agree on entries.
A reader at one desk interprets the entries in slot order. The tape
contains no customer's receipt, no application checkpoint and no
printer. Where two readers disagree, replay of the protocol alone
cannot decide which service we meant to offer.

Run any row with `cargo test --locked --offline NAME -- --nocapture`
from this directory. To keep the films, set the corresponding variable
to a fresh directory, for example:

    FORGET_OUT=target/forget cargo test --locked --offline forget_me -- --nocapture

| NAME | Films | Protocols |
| --- | --- | --- |
| forget_me | FORGET_OUT | both |
| abandon_twice | ABANDON_OUT | Multi-Paxos |
| last_answer | LAST_ANSWER_OUT | both |
| may_forget | MAY_OUT | both |
| not_three | NOT_THREE_OUT | Multi-Paxos |

## Don't do it twice

At 60 Ada submits A1 to isolated Two. At 72 she tries Zero. That
copy gets in first. At 90 we submit a command to retire the answer.
Ada never asks again.

In `paxos-true.jsonl` Two learns of the retirement at line 1192.
At 1315 it asks to put A1 in a fresh slot. The **first** copy was
still waiting inside the proposer. The protocol doesn't interpret
retirement. The reader has to.

Both readers throw away Ada's reply. One forgets the name as well.
Bob gets three. The other remembers the name is spent. Bob gets two.
Omit the first submission and both give Bob two. The Raft follower
didn't carry the copy forward here. Don't mistake that for a general
guarantee against delayed work.

## Did it go through?

Now try to stop the work itself. The first command for a name wins:
take a number or prevent the issue. A repeated cancellation asks
which won. Ada and Cy both submit to isolated Two. Cancel one order
at Zero. Let the waiting copies through. Cancel the other.

    stop Ada   A1   C1   stop Cy   |   stop Ada   stop Cy   B1
    stop Cy    A1   C1   stop Ada  |   stop Ada   stop Cy   B1

At the bar the same two names are spent. Four slots read. One ticket
issued. The entire tape after the bar matches byte for byte. Bob gets
two in both. But when Ada repeats her cancellation, only in the top
book can we tell her it was in time. A list of spent names is enough
to refuse both orders forever. It doesn't say who got the ticket.

## What number did I get?

Keep the cursor, next free number, highest order ID, last order and
last answer. A4 got three. Ask about A1 by submitting it again.

    past           A1   A5
    A1 A2 A4        1    4
    A2 A1 A4        2    4
    A2 A3 A4        4    5

Even a list of every successful name can't distinguish the first two
pasts. In the third, treating every ID below four as already done
would lose a new order. For each protocol separately the tape from
the submission of A1 onward matches across all three runs. Nothing
later in those runs repairs the loss. A contract requiring an
acknowledgement before submitting another order would be a different
experiment.

## May forget or must not tell?

Two knows A1 got one. Isolate it. Retire A1 or A2 elsewhere. At 87,
Two has the same evidence in both films. If retirement releases the
desk from the obligation to answer, it can still tell the truth.
If retirement forbids disclosure, the question now depends on what
happened elsewhere. Two can decline both. It can't answer whenever
permitted and stay silent whenever forbidden. The first difference
reaches it at 112.

## A pencil exercise

    A1   ___   B1   D1   C1

Cross out a number strictly between two possible numbers for C1.
Closing up the gap looks innocent. What assumption did you just make?

Try the five films in `not_three`. Two sees the same 214 endpoint
rows in each. If C1 fills the blank, Cy gets two. Otherwise Ada,
Bob and Di all precede Cy. A repeat of one of those orders gives
Cy four; a fresh one gives Cy five. **Never three.** The films show
what can happen. The argument about who must precede Cy rules out
what can't.
