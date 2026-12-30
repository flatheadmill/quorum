# Who lets the letter out?

Ada and Bob both start their notebooks at 7. Zero is the desk
that answers them. Here's the beginning of a Multi-Paxos run:

| Input to Zero | Effect 0 | Effect 1 | Effect 2 |
| --- | --- | --- | --- |
| 39 | Claim slot 0 | Publish ticket one | Answer Ada, attempt 7 |
| 42 | Claim slot 1 | Publish ticket two | Answer Bob, attempt 7 |

Let Ada's letter out. Write Bob's page and substitute an error
for the call that would sync it. Stop Zero. Give the pipe to a
reader and let it drain all the way to EOF.

Two questions:

1. Can the pipe contain Bob's ticket?
2. Can the replacement desk give Bob his ticket?

## Two kinds of evidence

No to the first. The writer must stop before handing Bob's letter
to anything that could deliver it independently. Even putting it
in a relay's queue would be too much. Ada's successful sync didn't
cover Bob's page. The two letters even have the same position in
their respective answers. Neither 7 nor 2 identifies the handoff.

Yes to the second, in this experiment. We stopped a process, not
the machine. We wrote the whole page before injecting the error.
The replacement can find it. Give Bob a new attempt, 8, before
any peer speaks. It's a new request for a new reply, to the same
address. The replacement doesn't finish the previous clerk's work.

In this endpoint the Save attempt is itself the page. A complete,
checked record can survive without a result saying the previous
writer heard success. A Send attempt records the letter, too, but
it cannot put a copy in anyone else’s hands.

Cut the file back to just before the page attempt and ask again.
The old answer still says exactly what ticket to issue. But a
plan to write a page isn't a page. This time Bob hears Unknown.

## Can the desk tell Bob whether it sent the first copy?

Make the page safe. Write down the attempt to send Bob's ticket.
Now try two different failures:

* Fail the sync of the attempt. No letter for Bob enters the pipe.
* Let the sync succeed. Write the whole letter to the pipe, then
  report an error on the outlet's flush. The reader gets Bob's
  letter.

The desk's two files match byte for byte. They still match after
a fresh process answers Bob's lookup. Both end the first life
with the same open attempt. Giving him his ticket now doesn't
settle whether the first copy got out.

## What if the sender cheats?

Give a faulty host a second writer to the pipe. It sees the plan,
copies Bob's letter out early and hits exactly the same error.
Its local file agrees byte for byte with the honest failure. Both
replay. One pipe contains a letter that the other doesn't.

Look up the extra frame by sender, life, input and position in
this run. The flush error left a matching Send attempt. This
cheating writer left none. We have the whole file in this test.
A copy cut short at an earlier row would leave the question open.

This is why the test reads the pipe, and why the component that
enforces the rule needs to own the only way out.

## Two letters in one answer

A single wake can produce two letters to different peers. Let
the first through and refuse the second. The first permission
must not be reusable, even within one answer. The test checks
the whole pipe and compares every visit to the gate with the
corresponding Save or Send attempt, in order.

## What if there is nothing to write?

Try the Raft opening at desk One. At tick 29 it receives the same
append twice. The first time it adds Bob's job to its log. The
second time it's already there. Both replies say the log matches
through position 2.

| Where the barrier fails | Matching replies on the pipe |
| --- | ---: |
| Saving Bob's job | 0 |
| Recording the second attempt to send | 1 |
| Neither | 2 |

Don't count distinct payloads. And don't require a new Save in
every answer. One has to be able to acknowledge the same entry
again without appending it again.

[Run the experiment](../tests/release.rs) with both protocols:

    cargo test --offline --locked --test release

Only the tested endpoint runs in the child. Its inputs come from
the [two notebooks](two-notebooks.md) films. The pipe tells us
what escaped, not whether anyone received it. Substituting an
error exercises the decision to stop. It doesn't simulate a
damaged device or establish what a power cut would leave behind.

There is one piece you have to read in [the driver](../src/release.rs).
On success, it calls `sync_all` itself before writing the frame.
In a throwaway copy we replaced just the call to
`journal.file.sync_all()` after the fault hook with `Ok(())`.
All four release tests still passed. They tell us whether the
writer stops on refusal. The pipe doesn't observe sync calls
during creation, reopening or the release of a letter.
