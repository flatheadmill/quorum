# Even with Zero's file

In [Forty good lines](forty-good-lines.md), the operator
couldn't consult Zero. Its file contained a receipt that
would have ruled out the backup. This time take all four
files. Can you clear One to vote?

    KEEP_UNHEARD=1 cargo test --locked --offline --test unheard -- --nocapture

Go to the printed directory. Leave `displaced` alone. It holds
something the experimenter kept that the operator doesn't have.

## Which letter went missing?

Job one is on the books everywhere. Two goes down. Zero asks
One to accept job two. Zero records its own vote for it.

    sed -n '105p' one/won/0 | jq '{what,why,to,message}'

In **miss**, the proposal never reaches One. In **won**, it
reaches One but the reply never reaches Zero. Zero doesn't
print a ticket for job two in either case. The missing letter
is lost, not delayed. Zero and One both stop.

    miss    Zero  ── proposal ──×            One
    won     Zero  ── proposal ─────────────> One
            Zero           ×── acceptance ── One

In miss, One returns intact. In won, we deliberately replace
One's journal with its backup from just after job one. This
breaks the storage agreement. Two campaigns with One and
Ada sends job three to Two.

Compare the finished files. Zero is file 0. Include it.

    for file in 0 1 2 3; do cmp one/miss/$file one/won/$file; done

Every byte matches. Every receipt can be traced to a Send.
A receipt demands a Send. A Send doesn't demand a receipt.

You know the files fit an honest history. You just ran it.

## What the operator can't see

Now take the displaced disk out of the drawer. Count votes
for slot one, the second slot. Read file, ballot, job.

    jq -c 'select(.what=="attempt" and .why=="save") |
        .record.protocol | select(.record=="accepted" and .slot==1) |
        [input_filename,.ballot,.value.name.order]' \
        one/won/0 displaced/one one/won/1 one/won/2

Zero and the original One chose job two. The restored One
and Two chose job three for **the same slot**. Ada has no
duplicate ticket to alert her. Nobody printed a ticket for
job two.

Can we clear One on the strength of these files? **No.**
Our promise is that a slot can never choose two different
jobs. Two majorities broke that promise before Ada could
show us anything wrong.

## Bring back the desk, not just its file

Go back to the same two pasts. This time we can actually
restart Zero on its intact disk. Leave One out. Let Two
campaign with Zero instead.

    for file in 0 1 2 3; do cmp zero/miss/$file zero/won/$file; done
    jq -c 'select(.what=="dispatch" and .message.type=="promise") |
        [.from,.message.accepted]' zero/won/2
    jq -c 'select(.what=="result" and .record.accepted.attempt==9) |
        [input_filename,.record.accepted.ticket.number]' \
        one/won/3 zero/won/3

The files still don't tell the two pasts apart. But job three
now gets ticket three in both. Zero can report its own vote
for job two without knowing whether One voted too. Two carries
that job forward.

Who printed ticket two, and for which job? Compare the two
continuations. The second column is the job, not the ticket.

    jq -c 'select(.what=="attempt" and .why=="save" and
        .record.published.slot==1) |
        [input_filename,.record.published.ticket.order.name.order]' \
        one/won/[012] zero/won/[012] displaced/one

With Zero back, both active desks print a ticket for job two.
Neither sends a reply to the old request. Ada has tickets
one and three. That gap doesn't tell her which past ran.

The intact majority preserved the old choice without having
to find out whether it was made. That doesn't make the backup
current.
