# Did the second letter get out?

If you want to deal the cards yourself, run this before reading on:

    KEEP_LETTERS=1 cargo test --locked --offline --test letters did_the_second_letter_get_out -- --nocapture | sed -n '/^Scraps: /p'

Give one reader file `0` in the printed directory and another
file `1`. These show only traffic between the two desks. Each
line gives the original local line number, action and body.
A receipt here means dispatch to the desk, not arrival at a socket.
The receiver sees the sender and body, not the envelope identity.

Assume intact prefixes of one run, one honest writer per identity,
no outside traffic impersonating a desk, at most one delivery per
attempt and no resending old work on restart. Neither input numbers
nor clock readings order different desks.

You have the mail from the first 125 lines of Zero's journal and the first 71
of One's. Both files start at the beginning. Somebody has torn off
the bottom of each page. Here's the mail we're interested in:

| Zero | One |
| --- | --- |
| 112. Heard “yes, through 2” from One. | 62. Tried to send “yes, through 2” to Zero. |
| 125. Heard “yes, through 2” from One. | 67. Tried to send “yes, through 2” to Zero. |
| | 68. Started up again. |
| | 71. Heard “committed through 2” from Zero. |

Read down each column. **Don't read across.** These aren't clocks.
No other letters on either scrap have those contents in those
directions. In particular, *Zero hasn't sent that last letter yet*
on the page you have.

The road can hold a letter or deliver letters out of order. It
doesn't invent or copy letters. The only way a letter gets out
is through [the desk's outlet](who-lets-the-letter-out.md). The
desk records the attempt before handing it over. The result of
the second attempt is missing.

Did that second letter get out? If so, which time did Zero hear it?

<details>
<summary>The postmaster's answer</summary>

There is no attempt to send “committed through 2” above the
tear at Zero. Its attempt must come after both receipts, whatever
the rules of the protocol.
One has already heard it. Everything below the tear on One's
page is therefore too late to supply either receipt.

Two receipts, two eligible attempts. Both letters got out.
Either could have arrived first. We haven't filled in the missing
result. A writer can report an error even after handing over
a whole letter.

Allow copies and Zero could have heard the first letter twice.
The experiment plays all three roads. The two journals in each run agree byte for byte with their
counterparts through the restart and the advertisement.

</details>

## Now tear off seven more lines at One

Line 64 ends just as One takes a request. There's no attempt,
no proposed answer, not even a note that the turn finished.
Zero's last line also ends at the start of a turn.

Can you still **prove** the second letter got out? This time
you're allowed to read Raft. These are **all** the
Append requests and responses between these desks on your scraps:

| | Requests | Responses |
| --- | --- | --- |
| Zero | sent at 39, 60, 75, 86, 95 | heard at 45, 64, 99, 112, 125 |
| One | heard at 25, 34, 46, 55, 64 | attempted at 32, 44, 53, 62 |

Here “sent” means an attempt. Can you tell whether the request
One took on line 64 got an answer out?

<details>
<summary>The Raft reader's answer</summary>

[Raft](../src/raft_time/policy.rs) answers an Append once, to its
sender. That's the only place it makes this response.
[The desk](../src/tickets/desk.rs) forwards that Send once.
A restart doesn't repeat the old turn's unfinished work.

Start with Zero alone. Five responses need five different requests.
All five requests made the round trip. A sixth request can't have
returned before Zero wrote line 125.

Could One's line 64 be a later request? Only four response attempts
precede that line. At least one of the five responses Zero heard
had to leave One after line 64. That puts all five dispatches at
One before Zero finished its scrap. All five requests are accounted
for. The fifth dispatch had to answer.

Naming the missing attempt takes one extra step: running the
deterministic answer in the state that One had reached. In this run, input 34 in
One's first life already finds the entries in the log. The Send is
effect zero. Compare the requests on lines 55 and 64 of One:
the first put Bob in the log (Save attempt on 60). Both advertise
commit zero, which One has already claimed. Stop at line 63 and that name is no longer certain.
We restarted One there and gave it the same request, still numbered
34. It claimed slot zero again before replying. The Send became
effect one in the next life. Zero's journal didn't change by a byte.

</details>

## Try a wrong answer

Hold the second receipt at Zero until *after* it advertises the
commit. Now a fresh One can hear the advertisement and supply
a third identical answer. Compare the two directories named
`late-AB` and `late-AC`. Even the longer files agree. In one run
the second letter got out. In the other it didn't.

Give someone just `short`. Every pairing using the visible letters
needs the second letter. Those files are also prefixes of
`late-AC`. Finding a way to pair everything you can see doesn't
mean you can see everything you need.

## Play

    KEEP_LETTERS=1 cargo test --locked --offline --test letters did_the_second_letter_get_out -- --nocapture

This time the command prints the answers. Under Journals, use files `0` and `1` in `fence`.
Take the first 125 and 71 lines with `head`. Try 124 and 71,
then 125 and 70. The postmaster's argument fails at both cuts, for different reasons.

At 124 and 71, compare `fence` with `late-AC`. All of One and
the first 124 lines of Zero agree. In one run the second letter
escaped. In the other it didn't. Even knowing Raft won't help.

At 125 and 70 the postmaster can't exclude a fresh, unsolicited
status report below the tear at One. Raft can. The order test
asks what the visible letters rule out, not whether the software
could actually write every letter we imagine.

At 125 and 71 there is no way to match all receipts using only
visible attempts. That's the missing advertisement again, not
a contradiction.
The relay's answer key for the disputed deliveries is in
`stubs.json`. The reader doesn't get that file.

[The road](../tests/letters/road.rs) uses scripted local inputs,
real pipe frames for the disputed letters and separate local
journals. It isn't a live cluster. In the late runs we reproduce
Zero's opening to obtain the pulse and check the entire prefix
against the final run. We trust one honest writer per identity,
intact prefixes of the same run and no traffic from another run.

    cargo test --locked --offline --test letters read_aloud -- --nocapture

[The post office](../tests/letters/post.rs) also plays with two
longer films, assuming all possible origins are on the pages.
Pick a proposed pairing. Read aloud in turns. Stop at a receipt
until the other reader has reached its proposed attempt. Can you
both finish?

In the Raft film only four of 576 assignments work. In the
Multi-Paxos film all 720 work. Its interchangeable letters are
two batches of heartbeats. These are counts of consistent orders
for these two desks, not counts of possible executions of the whole
cluster or a comparison of the protocols.
