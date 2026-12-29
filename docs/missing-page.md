# Which message printed the second ticket?

    cargo test --locked --offline --test missing_page -- --nocapture

Multi-Paxos desk Two votes for Ada's first order, then misses the
decision while it's down. It comes back in time to vote for the
second order and learn the decision for slot 1. Ada already has both
tickets from Zero. Ask Two about the second one. It says Unknown.

Two isn't denying the decision it just heard. It can't number that
order without knowing what came before it. Its vote for slot 0
doesn't tell it what won.

After that first lookup, at tick 40, try four continuations.
Don't submit any more work. Ask Two again at 90.

| Restart at 40 | Two publishes | Reply |
| --- | --- | --- |
| Neither | nothing | Unknown |
| Two | nothing | Unknown |
| Zero | both pages at 54 | ticket two |
| Zero and Two | both pages at 54 | ticket two |

The second lookup doesn't fix anything. In these runs Zero's new
campaign brings both decisions back to Two before that lookup.
Without it we saw no repair through tick 95. This is a reason to
ask how a lagging replica catches up under a stable leader, not a
recommendation to restart one.

Cover the last column. Even the middle column hides a difference.
Read the parent input of each publication. When Two stays up,
learning slot 0 lets it publish **both** pages. When Two restarts,
it has lost the pending decision for slot 1. Learning slot 0 buys
just the first page. Another message in the same tick buys the
second. Its two votes survived either way.
