# Whose file do you open?

    KEEP_FOLD=1 cargo test --locked --offline --test survivors whose_file_do_you_open -- --nocapture

Go to the printed directory and enter **B**. These files are
complete journals of stopped processes. Start with just the
first 40 lines of file **2**. Leave the others face down.

    sed -n '1,40p' 2

Three desks vote. Two different desks must accept the same
order in the same slot on the same ballot to choose it. Zero
proposed an order for slot zero on ballot [1,0]. Zero is gone
now. Two took over with ballot [1,2].

Take a slip of paper. Write in the name on the order. Below it
put the initials of the voters whose acceptances you can show.

    Order: ___________________
    [1,0]     ____    ____
    [1,2]     ____    ____

## Two pieces of paper

At 38 pencil in the initial you can support with a report.
At 40 Two has a second promise. Does that put another initial
on the top row? Write down which order Two must propose at 54
if it fills slot zero. Then look.

    sed -n '54p' 2 | jq .message

Now open files **1** and **2** in full.

Read down. The numbers at either edge belong to the file on
that side. Cover One's file and 49 goes away; 38 stays.

    One                                           Two
     30  Accepted under [1,0]
         (replacement)
     43  <────────── Prepare [1,2] ────────────── 24
     49  ─────────── Promise [1,2] ─────────────> 38
                     I accepted Ada's order
                     at zero under [1,0].
                                                  40  Own promise: empty

Ink an initial only when you have that desk's own record.
Every Save attempt here has a result. Find the completed saves:

    jq -c 'select(.what=="result" and .why=="save" and
        .outcome=="fulfilled" and .record.protocol.record=="accepted") |
        [input_filename,input_line_number,.record.protocol]' 1 2

Can you fill in the top row? Did the order win the old ballot?
Has Ada received her ticket?

Two files are still face down: **0** is the old proposer's,
**3** the customer's. Choose either one. What can you settle
now? What do you still need the other file for?

---

## Turn the paper over

Come back up to the printed directory. Compare the **entire**
files, including everything after the replacement.

    for voter in 1 2; do
        cmp A/$voter B/$voter
        cmp B/$voter C/$voter
    done
    cmp A/3 B/3
    cmp B/0 C/0

All six comparisons are silent.

* In A, Zero never opened its own proposal. Only One accepted
  on the old ballot. Zero even heard One say so. One vote.
* In B, Zero also accepted. Two votes. The courier held the
  complete reply.
* In C, the customer opened it. Read the last five lines of C/3.

Open the customer's file first in B and you could be reading A.
Open Zero's first and you could be reading C. The courier's
hands are outside the files. Even together the files don't tell
you that a missing reply is still in transit rather than lost.

On the new ballot the same two desks accept in every story.
Find the completed saves at One 61 and Two 65. That's the pair
of initials. Two counts its second reply at 70, from itself,
and finishes writing the ticket at 80. Those are three different
facts. None tells you whether the first ballot won.
