# Which desk comes back?

Zero proposed Ada's order. One accepted it. Zero didn't even
open its own proposal. Nobody heard a vote come back. Now both
desks have stopped.

Two can bring **one** of them back. The other stays closed.
Ada has a different job for Two. What number will it get?

    KEEP_MIRROR=1 cargo test --locked --offline --test mirror -- --nocapture

Go to the printed directory. Lay out the old files. Use the
copy of each desk that stayed closed. There's nothing below
the crease in that copy.

    Zero                         One
    Proposed: Ada, job 1         Accepted: Ada, job 1
    Accepted: nothing            Ballot [1,0], slot zero
    01-1/0                       01-0/1
    ----------------------- crease -----------------------
                 Two + ___________

Pick a desk. Leave the other file where you can see it.

## Pull your desk across the crease

Set `desk=0` or `desk=1`. Read the promises Two received:

    desk=0
    jq -c 'select(.what=="dispatch" and .message.type=="promise") |
        [.from,.message.accepted]' "01-$desk/2"

What job must Two put in slot zero, if any? Write your answer
before you look at what Two sent the customer.

    jq -c 'select(.what=="attempt" and .why=="send" and .to==3) |
        .message.ticket' "01-$desk/2"

The courier keeps the reply. Don't look for it in Ada's file.
Go back to the crease. Pick the other desk. Keep your first
answer on the table.

## Put the two futures side by side

    Bring back Zero             Bring back One
    ----------------------- crease -----------------------
    Zero reports nothing.       One reports job 1.
    Two reports nothing.        Two reports nothing.
    Job 2 gets ticket 1.        Job 2 gets ticket 2.

Look up at One's acceptance on the left-hand future. It's
still there. No one erased it. It was the only acceptance,
and neither voter in the new majority knew about it.

Now change the past. The two digits before the dash tell you
whether Zero and One, respectively, accepted the first job.
The digit after the dash tells you who came back. Try 10,
then 00 and 11.

    for past in 01 10 00 11; do
        echo "$past"
        jq -c 'select(.what=="attempt" and .why=="send" and .to==3) |
            [input_filename,.message.ticket.number]' "$past-0/2" "$past-1/2"
    done

In 11 the first job was chosen even though neither desk heard
a vote come back. You can't put together a majority without
somebody who accepted it. In 01 you can, but you don't have to.

Ticket one for job 2 rules out 11. Ticket two with One back
fits both 01 and 11. Compare the files of everyone still here:

    for file in 1 2 3; do cmp 01-1/$file 11-1/$file; done
