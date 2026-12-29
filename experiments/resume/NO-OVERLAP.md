# Did the two votes miss each other?

Can we **prove** One and Three never held [2,0] together as their
latest durable acceptance in slot 0? Two experiments. In the first
both voted; join their two ordered transcripts. The second needs
only one transcript, but asks us to trust what a letter means.

From `experiments/resume`, use fresh directories:

```sh
NACK_OUT=target/wires cargo test --locked --offline no_overlap -- --nocapture
MESSENGER_OUT=target/post cargo test --locked --offline messenger -- --nocapture
```

All eleven tapes (`.jsonl`) are native runs, strictly replayed and checked
by the independent account. The `.json` files are views, not tapes.

## A refusal

Start with just `target/wires/two.json`. Count from one on each
machine, across restarts. Follow One's lane down, cross the wire
by matching message IDs, then follow Three's lane down.

    One                            Three
    1:19 saves [2,0]
    1:39 saves [3,0]
    1:55 attempts Nack ──────────→ 3:39 receives Nack
                                   3:48 saves [2,0]

One had already replaced its old vote when it sent this letter.
Three hadn't yet cast its old vote when the letter arrived. That's
the entire proof. **They never held [2,0] together.**

```sh
jq '.one[18,38,54], .three[38,47]' target/wires/two.json
```

Unlike the [Six clocks](README.md#six-clocks) cast, Three also runs
for office. Its low Prepare [1,3] wins no promises. Delay that Prepare
on its way to One. The reply is a Nack saying One has already promised
[3,0]. Three ignores it: no desires, no change of state. A message to
Three's losing proposer doesn't raise Three's own acceptor watermark.
Its old Accept is still good when the road from Zero reopens.

### What didn't work

If One has **only promised** [3,0], it sends exactly the same Nack.
A promise leaves its old acceptance in place. And even a Nack sent
after the new vote doesn't settle this if it arrives too late.

    One sends Nack       Three receives before old    after replacement
    before replacing         22-23-{24,28}            22-29-{24,28}
    after replacing          26-27-28: NO             26-29-{24,28}

The numbers name world steps: the low Prepare reaches One, its Nack
reaches Three, the old Accept reaches Three. These are selected
witnesses, not an exhaustive search. Each brace is two whole films:
24 has overlap and 28 doesn't. Their six ordered lanes agree exactly,
even with the original Six clocks row-based names. In the lower
left cell it isn't the lack of a twin that proves anything.
It's the path above. The world lines there are 135, 255, 272, 311, 351.

Across cells, **all six save streams still agree**. Compare the ordered
endpoint files instead. The history of One gives only the row, Three
only the column. The other four histories are constant. Neither
endpoint in isolation has this proof. We're joining their testimony
afterwards; neither voter performs the join.

For that last comparison names matter. A sender's row number stamped
on a packet gives its recipient a counter on another machine. So
`src/clocks/refusal.rs` names each attempted Send and its desire by
(sender, incarnation, recipient), ordinal on that link, and kind.
All references follow the same renaming. No global clocks or counters.
The Nack has the same payload and link identity in all seven films.
We aren't claiming that raw Rust inputs match.

## Three knows the slot before voting

The messenger needs **no change of roles**. Hold Zero's mail to
Three until step 17. Five campaigns at [3,5]. Three is down through
Five's Prepare and Accept, then returns just in time for Five's
Chosen. Three commits the slot **before voting on it** at [2,0].

Put yourself at Three. Your complete disk at birth contains just a
promise to [2,0]. Your very first input is Five's Chosen for slot 0
at [3,5]. You didn't vote at [3,5]. With three acceptors, if you
trust the origin and the rule that Five only sends Chosen after a
matching majority, **both One and Two must have voted at [3,5]**.
Neither can still have [2,0] as its latest when you cast it. This
inference uses protocol semantics, not just an arrow between lanes.
It doesn't require Three to have raised its own promise.

Now ask a different question. **Did my vote complete [2,0]?** Give
One and Two a turn apiece at steps 4 and 5. Both die before replying,
either side of saving the old vote. A second submission of the same
value at step 5 reaches a live Zero only in the film with no votes to
adopt. In the others it hits a closed door. We don't infer operation
identity from equal values.

    Votes at 4,5     Three commits   Three votes    [2,0] first quorum
    repeat   —             591            648             never
    adopt    One           592            649               649
    other    Two           592            649               649
    both     One, Two      594            651               123

These are one-based lines in the named tapes. In `both.jsonl`, One
and Two held [2,0] together from line 123 through 222. **Three can
exclude overlap with its own vote, not an earlier overlap elsewhere.**
The earlier majority challenges the single-reader story.

All four films match even pooling Three, Four and Five's complete
lives (Four is down), **including raw input IDs, envelope stamps,
answers and portraits**. Their combined endpoint rows and all external
submissions match too, retaining world time but not global row numbers.
A submission isn't a dispatch. Simulator drops aren't endpoint testimony.

Add One to the pool: the only extra bit is whether One voted at [2,0].
Add Two *instead*: the only extra bit is Two's vote. For example,
Two can rule out its own vote in `repeat` and `adopt`, leaving no possible
earlier majority without Three. Even those four machines together can't
tell whether Three completed the old certificate or voted alone.

## How many steps between bells?

The reader found two open questions in the refusal film 26-27-28.
Could the old majority come **before** Zero commits slot 1? Before
the new majority for slot 0? Neither would contradict the Nack.

    STEP_OUT=target/steps cargo test --locked --offline one_more_step -- --nocapture

All six lanes agree across all four films (`.json`). The order on
the world tapes (`.jsonl`, one-based lines) does not.

    Film        Tick period     [2,0]     [3,0]     Zero commits slot 1
    original        10            351       255        301
    ten             10            283       238        341
    eleven          11            285       240        344
    hold            11            262       280        345

In ten, hold back One's Accepted instead of its Accept. Three's old
vote beats the Commit. In eleven and hold the **only** intervention
between films is holding the road from Zero to Two. In hold, the
old and new majorities complete in the same step, in that order.
One has already moved on when Three votes. They never hold the old
ballot together.

### Why change the period?

For these lanes under the schema-2 bench, suppose the old majority
comes first. Count from the Tick that starts Zero's new campaign.
The following are lower bounds, not just the schedule we ran.

    +1  One and Two receive Prepare
    +2  Zero receives the Promises and sends the new Accepts
    +3  One votes on the new ballot
    +4  One receives Three's stale Prepare and sends the Nack
    +5  Three receives the Nack
    +6  Three votes on the old ballot; Two can now vote on the new
    +7  Zero receives Two's Accepted
    +8  Zero receives One's Accepted and sends Chosen
    +9  Zero receives its own Chosen
   +10  Zero receives Three's old Accepted

`Simulator::step` freezes a batch in send order. Even a zero-delay
send misses this batch. Four pairs of arrivals in this table have
to be in **different** batches because their lane order reverses
send order:

* The stale Prepare was sent before the new Accept (+3 to +4).
* The old Accept was sent before the Nack (+5 to +6).
* One replied before Two, under our supposition: One has already
  voted when Three votes and Two can't have voted yet (+7 to +8).
* Three's old reply predates Zero's Chosen (+9 to +10).

Zero stays up to the end. A period of ten would put another Tick
on its lane at +10, even if that last reply got there first. No
such Tick. Eleven is just enough. This argument uses the bench's
batch rule, a common completed horizon and the period, **not** a
rule of Paxos or a conclusion from six paths and wires alone.

### Which bells are the same bell?

An input Tick has no round stamp. In these films everyone still
up at the end gets the last bell. On each uninterrupted final life
count backwards from the common end. This aligns the last Tick on
Zero with the last on Three even though Zero missed time. At a
shared step every ready message turn finishes before **any** Tick
turn starts. There is no need to know which node gets its Tick
first for that inference. On the other hand, equal local counts
from birth, or merely knowing a common frequency, won't in general
align two lives separated by downtime. The world tape's `when`
would give the pairing directly; it isn't in these lanes.
