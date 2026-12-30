# Can they give it away?

Ada has ticket one. Take away Zero, the only desk that has
printed it. Replace One with a fresh process on its own disk.
Two has never heard of the order. Don't remind either of them.
Ask for a different job. What number will you get?

    KEEP_SURVIVORS=1 cargo test --offline --locked --test survivors -- --nocapture

In the printed directory, look in `raft`. Read this file first:

    jq -c 'select(.what=="result" and .why=="save") | .record' raft/3

Only Ada stayed up. Her file records two accepted tickets and
a duplicate answer to the first order. The second order got
number two. Who remembered?

## Follow the first answer backwards

Ada's first ticket came from Zero. Find the receipt in file 3.
Its origin names a Send in file 0. Read back to the dispatch
that prompted that Send. It's a successful Append reply from
One. Its origin takes you to file 1.

    sed -n '40,56p' raft/1

One stored the command. The only page One published in that
turn was a no-op, with no ticket. Those are different acts.
After replacement, One wakes first, wins Two's vote and brings
Two up to date. One prints ticket one before it hears Ada ask
for the second job. This is one election, not a claim about every
possible race.

## Now cheat

In four separate runs we substituted an older copy of One's
file. This is rollback of storage, **not** what the host does
on a crash. Each directory keeps the unaltered file as
`original`. Stop with the second answer in the courier's hands.

    for road in before-save through-save before-send through-send; do
        echo "$road"
        jq -c 'select(.what=="attempt" and .why=="send" and .to==3) | .message' "$road/1"
    done

Keep 46 lines and the new job gets ticket one. The old job
is right there in the dispatch and in the desire to save it.
Neither counts. Keep one more line, the complete Save attempt,
and the new job gets ticket two. No Save result is needed to
recover a record that's actually there.

All four collections pass local replay. Now try to explain
Zero's receipt at line 68. Even 52 lines at One won't do.
Line 53 is the Send attempt it names. With that line the files
can be read together again, even without the Send result.

Enough to keep a promise and enough to explain making it are
six lines apart. Given Zero’s receipt, an honest stop must
leave at least 53 lines at One: the host makes the Send
attempt durable before handing out the letter. That tells us
nothing about how the subsequent flush ended.

## Let the empty desk go first

What if Two wants the job? In `raft-two-first`, look at the two
pre-vote replies. The first request asks about term one, where
One already is. The second asks about term two. Now the term
is high enough. The log is still empty. One says no again. That refusal by itself
doesn’t prove One has the order. Even the no-op beats an
empty log.

In `paxos`, the first answer reached Ada but we stopped the
courier before it carried news of the decision to One. Two
starts with just as little information as it did in Raft.

    jq -c 'select(.what=="dispatch" and .message.type=="promise") |
        [.from,.message.ballot,.message.accepted]' paxos/2

Two's own report is empty. One reports having accepted the
first job in slot zero under ballot [1,0]. It doesn't say the
job won. It doesn't know. To fill slot zero under [1,2], Two
must propose that same job. Watch it fill slot zero before
it hears Ada ask for her second job.

In Raft the voter asks whether the candidate knows enough.
In Multi-Paxos the voter tells the candidate something it
has to know.
