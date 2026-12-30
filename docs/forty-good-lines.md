# Forty good lines

Zero is gone. You have a working disk from Two, a backup of
One and Ada's notebook. Every ticket One printed is in the
backup. The file replays cleanly. Two agrees with it.

Can you count One as a voter?

    KEEP_FORTY=1 cargo test --locked --offline --test forty -- --nocapture

Go to the printed directory. Make a folder for the operator.
Give it only the evidence available before restart.

    mkdir operator
    cp won/backup operator/1
    head -40 won/2 > operator/2
    head -24 won/3 > operator/3
    jq -c 'select(.what=="result" and .why=="save") |
        [input_filename,.record]' operator/*

All three have job one. Ada also has a question outstanding
about job two. What could the missing desks have done about
that job? Write down what you would need to know before you
let the restored voter help issue another ticket.

## Two restarts

Two was down for job two. Its copy of the proposal was dropped,
not kept for later.

* In **miss**, One never got the proposal for job two. Its
  original disk comes back intact.
* In **won**, Zero and One accepted job two. The courier holds
  the reply to Ada. One never heard the decision. We substitute
  the backup for One's disk and let it vote under its old name.

Only the second run breaks the storage contract. This is a
deliberate rollback, not what happens on an ordinary restart.

In both runs Two and One take job three. Ada opens the answer.
Stop there, with the old envelope still in the courier's hands
in the second run. Compare everything the operator can see:

    cmp miss/1 won/1
    cmp miss/2 won/2
    cmp miss/3 won/before

All silent. What number did Ada get for job three?

    tail -1 won/before | jq .record

## What the backup left out

We kept the displaced disk. Look at the eight lines after the
backup ends.

    tail -8 won/absent
    sed -n '45p' won/absent | jq .record

A vote, not a ticket. The old majority was Zero and One.
The new majority is One and Two. They have a name in common.
They don't have the vote in common.

Who could have warned you? Zero heard a letter from One
newer than this backup. Compare the origin with the Send
attempt. Zero wasn't in the room when you had to decide.

    sed -n '119p' won/0 | jq '.origin'
    sed -n '47p' won/absent | jq '{node,incarnation,parent_input_id,index}'

Leave the envelope closed. What did the three desks print
in slot one? Read each line as file, job, ticket.

    jq -c 'select(.what=="attempt" and .why=="save" and
        .record.published.slot==1) | .record.published.ticket |
        [input_filename,.order.name.order,.number]' won/0 won/1 won/2

Now let the courier finish the trip. Compare **intact**, where
we kept the vote. Same original decision, same old envelope.

    cmp won/0 intact/0
    jq -c 'select(.what=="result" and .record.accepted) |
        .record.accepted.ticket | [input_filename,.order.name.order,.number]' won/3 intact/3

In won, jobs three and two both have ticket two. In intact,
they have three and two. Ada checks answers by order name;
both entries fit her notebook. The old envelope exposed the
mistake. It didn't cause it.

The operator needed evidence that One hadn't forgotten a vote.
Recovering every ticket it printed couldn't supply that evidence.

One fact isn't in the files: **you restored a backup**. You
know that because you did it. Zero's receipt can rule this
copy out even without the displaced disk. A lack of objections
from Two can't clear it to vote.
