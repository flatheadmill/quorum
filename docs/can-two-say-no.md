# Can Two say no?

Here is Ada's notebook. You can write the next line.

    26  Sent order A1 for a regular job.
    30  Asked the office about A1.
    44  Unknown.

Ada still wants one regular job. She's going to send for it again
now. Do you put A1 or A2 on the envelope?

    cargo test --locked --offline --test can_two_say_no one_want -- --nocapture

Before you look at the result, what would you like to know?

## Ask somebody connected

[Two caught up](quiet-desk.md). At 38 all three books agree.
Now cut Two off from its peers but leave its office open. Ada
and Bob each send an order. Hold one letter. The other customer
has ticket two by 42.

Ada asks Two about both her orders. It knows her first ticket
and says Unknown for the second order. It says that even in the
run where Ada is holding ticket two. Swap whose letter we held
and *every input* to Two through 54 stays the same.

## Ask a majority

Start again. No partition. All three disks have Ada's order at
28. Zero publishes and sends Ada her ticket at 29. Stop Zero
right there. In Multi-Paxos we caught it before it could send
the three Chosens. In Raft it finished its turn but hasn't told
its peers how far it committed.

At 30 Ada puts ticket one in her notebook. Only then does she
ask both surviving desks. Read the rows in order; the tick alone
won't tell you which came first.

At 34 she writes Unknown twice. Both answers are fresh. Both
books are behind. The write majority and the two desks she asked
have voters in common. The voters kept their promises. They
haven't published a single ticket.

Leave Zero down. After an election both desks can give her the
original ticket. Nobody had to place another order.

## Read every book

Back to the notebook at the top. This time the office asks Zero
itself. Even if you could see every disk at 33, when the answer
gets back to the office, you wouldn't find the order. It's still
on the road. Hold the answer until 44.

* Let the order arrive at 36. By the time Ada hears Unknown,
  all three desks have published her ticket.
* Let it arrive at 48. When Ada hears Unknown, none has even
  seen the order.

Hold the ticket until 55 in both runs. Even if you read Ada's
notebook to the end, you can't tell which run you were in.

## Your move

| Envelope at 44 | Original arrived at 36 | Original arrived at 48 |
| --- | --- | --- |
| A1, regular | One job page, one ticket | Two job pages, one ticket |
| A2, regular | Two job pages, two tickets | Two job pages, two tickets |

With A1 the retry either finds the ticket already issued or
reaches Zero alongside the original. In the latter case both
orders get a place in the log. The second page repeats the
first ticket. Ada receives two copies of ticket one either way.

With A2 she receives tickets one and two. How was the service
supposed to know she only wanted one job?

[The four experiments](../tests/can_two_say_no.rs) play under
both protocols. They count job pages separately from Raft's
opening no-op. They don't turn Unknown into a promise. It
closes the lookup, not the order.
