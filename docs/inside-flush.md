# While the writer is still inside flush

You have two desks and a pipe. Zero writes a complete letter.
It is still inside the call to flush its output. May One already
have answered?

Try this with Raft's first pre-vote and with a Multi-Paxos Prepare:

    cargo test --locked --offline --test inside_flush -- --nocapture

[The experiment](../tests/inside_flush.rs) borrows the configuration
of the ticket desks, not a recording of what happens next. Start
Zero. Let its own first deadline tell us how far to move its
clock. Hold the other letters, including any addressed to Zero
itself. We want the one going to One.

The writer puts the line into the pipe. Our wrapper around flush
waits for permission to return after the underlying pipe flush
has returned. A reader takes complete lines as
they become available. It cannot wait for EOF: we won't close the
writer until One has finished its answer.

One gets the frame, not the writer's report. It dispatches it
at 1 on its own clock. There's no need to synchronise that clock
with Zero's. We inspect the reply at One's outlet and replay
One's file. We also read Zero's journal **while it is still
waiting**. The Send attempt has no result.

One's files tell different stories in the two protocols.
Raft grants the pre-vote, echoing the round. It hasn't saved
anything. The Multi-Paxos acceptor has already recorded its
promise for the ballot and the Save result precedes the attempt
to reply. One has made a promise before Zero knows whether its
request got out.

Now we let the wrapper report a flush error. Zero stops. We don't feed the
reply back to it.

## The other road

Run again, this time refusing the barrier on that same attempt.
Not a byte of that letter should reach the pipe. We check the
whole stream through EOF, including any earlier letters. A quiet
interval would tell us nothing.

Zero's journals are identical. The outgoing streams differ by
exactly the last letter. On one road the other desk has finished
answering it. On the other it never left.

So in a drawing of the two desks, where does the arrow start?
At the Send attempt, not at a successful result. The attempt
alone doesn't tell us whether to draw an arrow. For that we
needed the other end.

You still have to read [the writer](../src/release.rs) to see
that it calls `sync_all` before handing over the frame. The hook
can refuse that barrier. The pipe observes neither the system
call nor its position relative to the write.

These are concurrent desks in one test process, with a real pipe,
controlled local time and a deliberately unhelpful writer. The
reply is collected in memory. We haven't tested a socket, power
loss, leader election or eventual delivery. The timeout is there
to fail a stuck test, never to decide whether a letter left.

## An answer to a question nobody asked

There's another unfinished job on Zero's page. Start asked for
a timer. The host installed it. The timer fired. The answer to
that Wake asks for another timer, **after** the Send. Both cuts
leave the request on paper. Neither reaches the installation.

A scripted run can supply its own Wake. In a live run the host
must have a deadline due. A live Start is marked in the journal
so the reader knows which rule to apply.

[Try the timer test](../src/release/tests/live.rs):

    cargo test --locked --offline --lib the_due_wake_was_replaced

Take Raft to the last instant its clock can represent. It spends
its timer and can't schedule another. Add one more Wake at that
same instant, with a complete, empty answer. Replaying the answer
works perfectly. Raft really would do nothing.

The journal reader rejects the question. No timer was due.
