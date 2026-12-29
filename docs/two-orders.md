# Two unfinished orders

At 90 Ada hears about her first order. Is her second one finished?
Was there ever a moment when *both* needed answers?

Start with [the restarted desk](come-back.md). As before, Ada's first
submission was attempt 7. Its reply is still on the road. This time
give her two questions. Submit A2 on the direct road. Ask about A1
by name through Four. Change just when Ada submits A2.

```sh
cargo test --locked --offline --test two_orders
cargo test --locked --offline --lib tickets::customer
cargo build --locked --offline
q=target/debug/quorum
for name in $("$q" scenarios | grep '^two-orders-'); do
    "$q" "$name" > "target/$name.jsonl"
    "$q" replay "target/$name.jsonl"
done
```

## Read Ada's notebook

| Ending | At 31 | At 35 | At 90 | At 97 |
| --- | --- | --- | --- | --- |
| overlap | Submit A2 (8), look up A1 (9) | Accept #1 on 9 | Duplicate #1 on 7 | Accept #2 on 8 |
| serial | Look up A1 (8) | Accept #1 on 8, submit A2 (9) | Duplicate #1 on 7 | Accept #2 on 9 |

In the first row Ada has two unfinished orders when she asks for A1.
In the second she never does. At 90 in **both** films A2 is still
on the road to Zero. The overlap is at **Ada**, not the desk.

Four only forwarded a lookup to Zero. What if Ada submits the
original work again, this time at [another desk](another-desk.md)?

In Multi-Paxos compare lines 354–393 of the pair. In Raft compare
346–385. These are one-based JSONL lines. Then compare the entire
stretch from step 36 to just before A2 arrives. Even the sequence
numbers agree. The notebooks and parked envelopes still differ.

| Protocol | Identical rows | Ada records duplicate | A2 arrives at Zero | Zero publishes A2 | Ada accepts A2 |
| --- | --- | --- | --- | --- | --- |
| Multi-Paxos | 394–895 | 868 | 896 | 975 | 993 |
| Raft | 386–973 | 934 | 974 | 1032 | 1062 |

The road **from** Zero opens at 90, the road **to** Zero at 94.
The first actual A2 reaches the replacement then, with no customer
input since 35. Zero has had time to campaign again. It publishes
A2 at 96 in both protocols. These schedules don't show what happens
if Zero is not leading, or if A2 finishes before the old reply.

Ticket two alone doesn't prove that A1 was published once at Zero.
Look at line 545 in either protocol. Zero relearns A1, but doesn't
write another page for it. The [test](../tests/two_orders.rs) checks
the pages and compares all desk results except sends to Ada or Four.

## Which question did that answer?

The [customer](../src/tickets/customer.rs) reads the whole prompt
before looking at her notebook. Submission has exactly `name` and
`work`; a named lookup has exactly `lookup` and `lookup_via`.
The old `lookup_via` alone is unambiguous only with one name on
the pad, **not** with one remaining unfinished order.

The honest films alone can't catch a customer who files tickets by
their own names without checking the envelope. Put A1's true ticket
on A2's attempt. Both direct replies come from Zero; the sender check
isn't enough. Ada must check the name and work bound to the attempt
before deciding whether this number is old news.

A `misaddressed` note records the expected name and the entire reply.
Its Save's `parent_input_id` identifies the dispatch. It consumes
neither attempt. The notebook test checks that the true A2 reply
and the genuine late A1 reply are both still recognizable, even
in that order. That's a constructor test, not a fifth film.

## Two stamps on the same road

    cargo test --locked --offline --lib two_stamps -- --nocapture

In this [live control](../src/tickets/exhibit/stamps.rs), a test
double at Zero sends an extra copy of the original ticket just before
the genuine one. The script stamps the copy with the number Ada will
use for A2. Zero doesn't know that number yet. By delivery Ada does.

Both letters reach Ada at 90, from the same sender on the same route
in the same batch. She records the first as misaddressed, then
recognizes the second as a duplicate. At 97 she accepts ticket two on
the attempt the first letter tried to spend. Each decision points to
its own dispatch. The double changes the sends, not the recorded tape.

## A letter from a dead desk

    cargo test --locked --offline --lib old_letters -- --nocapture

An old letter can arrive after Zero dies. Can a new Zero *send* that
letter? In the claim cut of Come Back the first Zero never answered
attempt 7. Its replacement eventually publishes the right ticket. A
test double gives it the old return address and stamp. Ada accepts it.
Even strict replay with that double agrees.

Look at the sends on the tape. Which Zero heard attempt 7? Only the
first. The ticket book survives replacement; the list of people
waiting at the desk does not. The check pairs each reply with a
request dispatched to that life of that desk, on that path, with
that stamp. It doesn't ask whether the sender is still alive when
the letter arrives.
