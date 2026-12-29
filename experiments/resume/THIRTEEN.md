# The thirteenth letter

You're back at desk Two after a crash. Three desks vote. Two votes
for the same order in the same slot and ballot settle it. You have
six pairs of letters, one pair per slot. Each pair is a receipt from
Zero and One. Both desks voted yes.

The six slots read A1 B1 B1 C2 B2 D1. That's Ada's first order,
Bob's first twice, Cy's second, Bob's second and Di's first. A repeat
keeps its old number. Five distinct orders, five numbers.

Then a thirteenth letter arrives, all by itself. Zero voted yes on
C1 in slot six. Same ballot as the others. No letter from One.
C1 isn't in those first six slots, but Cy already brought that order
to Two twice, at times 60 and 120. Eve will be the next new customer.

**Whose vote for C1 can you vouch for? Can you promise six to Cy?
Can you promise it to Eve?**

## Open the mail

From this directory, using fresh output directories:

    LETTER_CUT_OUT=target/letters-cut cargo test --locked --offline one_letter -- --nocapture
    SILENT_OUT=target/silent cargo test --locked --offline silent_second -- --nocapture

These are recorded-time Multi-Paxos runs. Numbers are a reader's
reckoning, not replies to customers. The network in these runs can
deliver mail after its sender dies, even to a new life of the addressee.

Look at lines 1882–1884 of both `sent-1-without-*.jsonl` files.
The receipt arrives. Two hears it. Two asks the host to do nothing.
All 469 rows at Two across both lives through that close match, even
their line numbers. Only 45 belong to the new life.

Ask a reader of Two's fulfilled Commit records for C2's number. Three.
For C1? No answer yet. Now give that reader only the new life. It has
no answer for either: all six claims were in the old life (lines 282
through 1514). This reader uses no letters. The paired votes are
evidence for a different reader. Neither reader is a customer reply.

You can vouch for Zero's vote. You can't promise six to either customer.
The vote **reached you in both runs**. Now look at the letters that
reach the next proposer.

* Without One, Zero hears from Zero and Two (lines 1945 and
  1948). Zero reports its vote for Cy. Two reports no vote for that
  slot. Zero must carry Cy forward. Cy gets six and Eve gets seven.
* Without Zero, One hears from One and Two (1956 and 1959).
  Neither voted for Cy. Neither reports a vote for that slot. Eve
  gets six. Two heard about Zero's vote. That didn't make it Two's.

If you'd rather choose which desk goes dark, **rewind** to the end
of step 142, line 1837. The entire tapes match through there. The
choice happens at 1838, before the thirteenth letter reaches Two.

## Eve got seven. Was Cy already safe at the end of step 142?

In the second experiment Two sends to both peers before dying. One
crashes just before or just after saving its vote. It never sends the
reply. Leave One down. Give Zero the second Promise of its new campaign
(input 240, line 1956 or 1958 in the two `cut-*-with-0.jsonl` tapes).

Zero must offer Cy in both cases. Eve gets seven in both. Pool the
records of both survivors right to the end, removing only the global
row numbers. All 2,286 endpoint rows match. Yet in only one past had
a majority already voted for Cy by the end of 142.

Try the other continuation, `cut-*-with-1.jsonl`. Leave Zero down
instead and bring One back. Now Eve gets six if One missed the save,
seven if it made it.

One vote reported in a new majority's Promises can leave **this**
proposer no choice. Two matching votes in the old ballot leave
**every** future majority bound. Getting the same answer at the end
doesn't tell you when it became inevitable.
