# Ada has her ticket

Is her first order still on its way?

Ada asked for one job. Her notebook gave the request number 7.
The writer stopped without recording what happened to the letter.
When Ada came back she asked again **by name**. She didn't have
to remember the work or what number came next. The notebook
supplied both. This time the request was number 8.

Zero sent a ticket in reply to 8. Ada has it in her book:
ticket one. We've given you all three files, including Ada's.
Did letter 7 leave?

## What to look for

    KEEP_FIRST_TICKET=1 cargo test --locked --offline --test first_ticket -- --nocapture

Under the printed directory choose a protocol. Files 0 and 1
belong to voting desks; file 3 is Ada's. The third voter, Two,
takes no part. To read just Ada's notes:

    jq -c 'select(.what=="result" and .why=="save") | .record' refused/3

The order has one name, the envelopes have different names and
the ticket has a number of its own. Even an unanswered question
can come from a previous life. Look at the first Send attempt.
Does it have a result before the next Start?

## Take the courier's seat

On one road the host refused the barrier before releasing 7.
On another the entire letter went out, then flush reported an
error. Hold that letter. Let Ada retry at Zero and
record her answer before looking in the bag.

Only now give Zero the original letter. It is the first time
Zero has seen 7. Does it have to consult One? Is Ada surprised
to hear about a ticket she already has?

## Open the bag

From either protocol directory:

    for desk in 0 1 3; do
        head -n "$(wc -l < refused/$desk)" held/$desk | cmp refused/$desk -
    done
    tail -5 held/0
    tail -5 held/3

All three comparisons are silent. At the moment Ada records
ticket one, even the three notebooks together cannot tell us
whether the first letter left. We know it did on the second road
because the courier is holding it, not because of anything in
the files.

The last five lines at Zero are the arrival of 7 and a single
reply. Zero looks up the order by name and stamps the reply
with the old request number. No new proposal. One adds nothing.
Ada adds five lines too. Her last note says Duplicate, not Accepted. Compare the
ticket inside each note.

Now the notebooks **can** tell us that 7 left. Zero's receipt
names the very Send that Ada's old writer never finished
recording. Ada has an answer to both requests and still has an
open Send in the same file. Zero’s receipt proves the handoff.
It can’t tell us what flush reported. No later life fills in
that missing result.

## One question left

Had Ada seen ticket one when Zero first heard 7? On the held
road, yes. On the twin road Zero answers both letters before
Ada opens either reply. She still reads 8 first.

    for desk in 0 1 3; do cmp held/$desk twin/$desk; done

This time we compared the files all the way to the end. Knowing
which letter arrived doesn't give us a clock shared by two desks.
