# Which letter did Zero hear?

[Last time](did-the-second-letter-get-out.md) you got the desk's
copy of the contents. This time you get the envelope as well.

One tries to send three identical replies. Call them A, B and C.
B is the last thing it tries before it stops. C comes from the
replacement. On each of these roads Zero hears A and one more
reply. “Heard” means its host recorded a dispatch. It doesn't
mean the desk finished answering.

    KEEP_LETTERS=1 cargo test --locked --offline --test letters did_the_second_letter_get_out -- --nocapture | sed -n '/^Journals: /p'

At the printed directory, try:

    for road in late-AB late-AC held-B; do
        echo "$road"
        jq -c 'select(.source == "frame") | [.input_id, .origin]' "$road/received"
    done

Each directory holds two experiments. In the first, files 0 and 1
are the desks' journals with scripted inputs. In the second, we
run Zero again, replacing just the two disputed inputs with whole
frames from One's pipe. Its journal is called `received`. It takes
the place of file 0; it's not another log Zero has to keep.

| Road | What happened at One | Zero heard |
| --- | --- | --- |
| late-AB | Wrote B to the pipe, then reported a flush error | A, B |
| late-AC | B stopped at the barrier before the pipe | A, C |
| held-B | B crossed the pipe but the courier held it | A, C |

The last two receiving journals agree byte for byte. So do One's.
**“C came” isn't “B didn't go.”** We know the difference because
we watched the only outlet all the way to EOF. Zero didn't.
The pipe tells us whether B was there. The fault hook tells us
why One stopped. The courier knows which letters it held.

## Can we check the name against One's file?

Yes. Look for one Send attempt with that name, destination and
body. Don't require a result. B has none. And don't cross off a
Send when you find it: the courier might deliver a copy.

Now try a lie. In `late-AC/received` replace just the origin of C
at line 136 with the name of B, the open attempt on line 67 at
One. The result is byte for byte `late-AB/received`. One's files
already agree. Both local replays and the comparison between the
files pass. Yet B never reached the pipe in the run we edited.

That's why we trust the courier to keep each envelope intact.
The experiment supplies the peer as a constant, not through a
live connection. With one intact history per identity and a
trusted courier, a recorded frame witnesses a handoff, not the
outcome reported to the sender.

## Why not just put the sender's lifetime on the envelope?

Try two Multi-Paxos heartbeats from the same desk in the same
lifetime. They have the same contents. Deliver them in order,
reverse them, then deliver the first twice instead. The receiving
desk records three different histories. Take away just the
transport annotations and each file matches the same scripted
control, right through the next Accept and its recorded reply.
We compare journals here, not delivery of the reply.

    cargo test --locked --offline --test letters two_heartbeats_or_one_twice

The wire already carried the name: run, sender, lifetime, input
and position in that answer. The courier moves the whole frame.
The host records its name at dispatch; the algorithm sees just
the peer and body. Two deliveries of one frame are two local
events, not two distinct origins.

These experiments say nothing about a letter that reached a
socket but never made it to dispatch.

## Reading a file

This changes the local journal format. In `endpoint/2` every
message dispatch has a `source`. A scripted message has no
origin. A frame requires one. The reader checks that rule even
when the file ends at dispatch. It does not treat an old
`endpoint/1` journal as a script or upgrade one in place.
Use the corresponding build to read an earlier experiment.
