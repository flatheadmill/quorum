# Two notebooks

Bob sends first. Ada always asks at 26 and hears from Zero at 30.
Can Ada tell whether Bob's letter got through first?

```sh
cargo test --locked --offline --test two_notebooks
cargo test --locked --offline --lib tickets
cargo build --locked --offline
q=target/debug/quorum
for name in $("$q" scenarios | grep '^two-notebooks-'); do
    "$q" "$name" > "target/$name.jsonl"
    "$q" replay "target/$name.jsonl"
    "$q" prefixes "target/$name.jsonl"
done
```

Ada (3) and Bob (5) each start a fresh notebook. Both ask Zero
for regular work, order 1, attempt 7. Only the customer field in
the order name differs. These are two orders, not two attempts
at the same order. Neither customer votes.

## Cross the letters on the way in

In `two-notebooks-{paxos,raft}-bob-first`, Bob sends at 25 and
Zero hears him at 26. In **ada-first** hold just the road from
Bob to Zero until 28. Ada's letter reaches Zero at 27 either way.
Both questions reach the desk before it answers **either**.

| One-based JSONL lines | Paxos Bob first | Paxos Ada first | Raft Bob first | Raft Ada first |
| --- | --- | --- | --- | --- |
| Bob sends, then Ada | 220, 242 | 221, 231 | 234, 262 | 235, 251 |
| Zero hears the first, then the second | 223, 272 | 234, 258 | 243, 289 | 254, 267 |
| Zero saves ticket one, sends it | 310, 312 | 351, 353 | 310, 312 | 347, 349 |
| Zero saves ticket two, sends it | 404, 406 | 379, 381 | 367, 369 | 375, 377 |
| Ada accepts | 422 | 396 | 409 | 386 |
| Bob accepts | 367 | 424 | 357 | 399 |

Ignore the bench's serial numbers. Compare Ada's clock readings,
inputs and notebook. Only the ticket number changes. With two
she knows another name came first. Her letter doesn't say whose,
when it arrived, or what work it named. The [test](../tests/two_notebooks.rs)
checks both notebooks against the same two tickets in all three
books. The number follows book order, not send time. Raft's
opening no-op takes a slot but no number.

## Cross the letters on the way out

Now keep the books and both replies. Exchange just the destinations
of Zero's two Sends. Both recipients really are waiting for Zero
on attempt 7. Even a check that spends each admitted return path
exactly once can pass both wrong answers.

In `both_customers_used_seven` the [path check](../src/tickets/exhibit/stamps.rs)
compares each answer with the question that admitted **that**
path in that desk's life. Both fail. Each customer records a
misaddressed answer. Did that spend 7? Open each notebook on those
Saves and give it the genuine dispatch from the ordinary film.
Each accepts. That's a constructor probe, not a third delivery
in the crossed film.

## A name isn't a return address

The [desk](../src/tickets/desk.rs) keeps the sender alongside
each waiting submission. Neither the sender nor the attempt goes
into consensus. A restart loses the waiters. The customer field
of a name is part of the book key, not proof of who sent the letter.
These films have direct roads and no forwarding office.

In the desk probe `the_name_is_not_a_return_address` both letters
name Ada's order. Bob sent the rush offer. When regular wins,
the refusal goes to Bob whether his stamp says 7 or 107. This
tests addressing, not authorization.

Finally try `the_next_number_is_bobs`. As in [Competing Offers](competing-offers.md),
One hears rush A1 before Zero hears regular A1. Hold Zero's reply
so Ada gets One's refusal first. She still gets ticket one.
After Zero dies, One publishes a losing page in Multi-Paxos or
a no-op in Raft **before** Bob asks. Bob brings the very work
refused on Ada's 7, now under B1 on his own 7. He gets two.

Now restart One. Zero is dead. Hold back messages **from** Two,
including a Raft acknowledgement already on the road. One wakes,
hears Ada ask for regular A1 on attempt 9, and replies with one.
Those are its only two turns. Bob has the most recent ticket, but
Ada hasn't lost her place.

Try the opposite mistake in `one_order_in_two_slots`. Here the
book really does say A1, B1, A1, B2. Read the ticket numbers down
those four pages: 1, 2, 1, 3. Counting pages to issue the next
number would give Bob four.
